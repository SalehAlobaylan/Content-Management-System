package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"content-management-system/src/utils"

	"github.com/joho/godotenv"
	"gorm.io/gorm"
)

const ledgerTableDDL = `
CREATE TABLE IF NOT EXISTS cms_schema_migrations (
	version varchar(255) PRIMARY KEY,
	applied_at timestamp NOT NULL DEFAULT now(),
	checksum_sha256 varchar(64),
	execution_mode varchar(32) NOT NULL DEFAULT 'legacy'
)`

type migrationFile struct {
	Version  string
	Path     string
	Checksum string
}

var timestampedMigrationName = regexp.MustCompile(`^\d{14}_.+\.sql$`)

const (
	atomizationReliabilityMigration = "20260908120000_atomization_reliability.sql"
	checksumRepairAcknowledgement   = "I_UNDERSTAND_THIS_REWRITES_AN_IMMUTABLE_MIGRATION_LEDGER_ENTRY"
)

// These immutable historical files own their own transactions. They execute
// once outside the runner transaction; a ledger-write failure must be repaired
// with the explicit audited baseline command, never replayed automatically.
var legacyTransactionalMigrations = map[string]struct{}{
	"20260711030000_embedding_space_provenance.sql": {},
	"20260711040000_embedding_lifecycle.sql":        {},
	"20260711050000_embedding_campaigns.sql":        {},
	"20260712010000_ai_spend_governor.sql":          {},
	"20260712050000_ops_command_center.sql":         {},
}

func main() {
	if os.Getenv("WAHB_MANAGED_ENV") != "1" {
		_ = godotenv.Load()
	}

	var (
		applyAll         = flag.Bool("all", false, "apply every migration not recorded in schema_migrations")
		status           = flag.Bool("status", false, "print migration ledger status without applying files")
		check            = flag.Bool("check", false, "validate every pending migration without applying it")
		verify           = flag.Bool("verify", false, "verify checksums and require no pending migration")
		workPreview      = flag.Bool("work-preview", false, "read possibly effecting work that blocks local migration; never change work or schema")
		localSchema      = flag.Bool("local-schema-upgrade", false, "apply qualified schema-only changes while retaining expired processing history")
		inspectDrift     = flag.String("inspect-checksum-drift", "", "inspect one supported applied migration whose canonical file checksum drifted")
		repairDrift      = flag.String("repair-checksum-drift", "", "repair one supported checksum drift after replaying its additive SQL and verifying schema postconditions")
		expectedChecksum = flag.String("expected-recorded-checksum", "", "exact checksum currently stored in the ledger for checksum repair")
		repairReason     = flag.String("repair-reason", "", "operator reason recorded in audit_logs for checksum repair")
		repairAck        = flag.String("acknowledge-checksum-repair", "", "required acknowledgement token for checksum repair")
		baseline         = flag.String("baseline-through", "", "record timestamped migrations through this version as already applied without executing them")
		allowDestructive = flag.Bool("allow-destructive", false, "allow migrations containing destructive SQL such as DROP TABLE, DROP COLUMN, TRUNCATE, or DELETE FROM")
		bootstrapEmpty   = flag.Bool("bootstrap-empty", false, "allow reviewed historical large-table migrations only on an explicitly acknowledged empty local disposable database")
		dir              = flag.String("dir", "migrations", "directory containing CMS SQL migrations")
	)
	flag.Parse()
	if *workPreview && (*status || *check || *verify || *inspectDrift != "" || *repairDrift != "" || *applyAll || *baseline != "" || *allowDestructive || *bootstrapEmpty || flag.NArg() != 0) {
		log.Fatal("--work-preview is a read-only operation; it cannot be combined with another migration operation")
	}
	if *inspectDrift != "" && *repairDrift != "" {
		log.Fatal("--inspect-checksum-drift and --repair-checksum-drift cannot be combined")
	}
	driftCommand := *inspectDrift != "" || *repairDrift != ""

	if (*status && *check) || (*status && *verify) || (*check && *verify) {
		log.Fatal("--status, --check, and --verify cannot be combined")
	}
	if (*status || *check || *verify || driftCommand) && (*applyAll || *baseline != "" || *allowDestructive || flag.NArg() > 0) {
		log.Fatal("--status, --check, and --verify cannot be combined with --all, --baseline-through, --allow-destructive, or explicit migration files")
	}
	if driftCommand && (*status || *check || *verify || *bootstrapEmpty) {
		log.Fatal("checksum drift inspection/repair cannot be combined with status, check, verify, or bootstrap operations")
	}
	if *baseline != "" && (*applyAll || flag.NArg() > 0) {
		log.Fatal("--baseline-through cannot be combined with --all or explicit migration files")
	}
	if !*workPreview && !*status && !*check && !*verify && !driftCommand && !*applyAll && *baseline == "" && flag.NArg() == 0 {
		log.Fatal("no migrations selected. Use --status, --check, --verify, --inspect-checksum-drift, --repair-checksum-drift, --all, --baseline-through, or pass explicit migration filenames")
	}
	if *bootstrapEmpty && (!*applyAll || *status || *check || *baseline != "") {
		log.Fatal("--bootstrap-empty is only valid with --all and an apply operation")
	}
	if *localSchema && (os.Getenv("WAHB_LOCAL_PREPARATION") != "1" || *workPreview || *status || *check || *verify || driftCommand || *baseline != "" || *bootstrapEmpty) {
		log.Fatal("qualified schema mode requires a managed local migration apply; it cannot change recovery, baseline or bootstrap authority")
	}

	db, err := utils.ConnectDB()
	if err != nil {
		log.Fatalf("connect database: %v", err)
	}
	if *workPreview {
		files, err := listMigrationFiles(*dir)
		if err != nil {
			log.Fatal(err)
		}
		var report utils.MigrationWorkReport
		err = db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec("SET LOCAL statement_timeout = '10s'").Error; err != nil {
				return err
			}
			var err error
			report, err = utils.InspectCMSMigrationWork(tx)
			if err != nil {
				return err
			}
			applied, err := appliedVersions(tx)
			if err != nil {
				return err
			}
			if err := verifyAppliedChecksums(files, applied); err != nil {
				return err
			}
			pending, err := selectMigrations(files, applied, true, nil)
			if err != nil {
				return err
			}
			if len(pending) > 0 {
				err := utils.CheckLocalMigrationWork(tx, localMigrationIdentities(pending))
				var blocked *utils.MigrationWorkBlockedError
				if errors.As(err, &blocked) {
					report.BlockedBy = &blocked.Blocker
				} else if err != nil {
					return err // Unreadable work cannot become migration authority.
				} else if report.State == "blocked" {
					report.SchemaUpgradeReady = true
				}
			}
			return nil
		}, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
		if err != nil {
			log.Fatalf("migration work preview: %v", err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			log.Fatal(err)
		}
		return
	}

	files, err := listMigrationFiles(*dir)
	if err != nil {
		log.Fatalf("list migrations: %v", err)
	}

	// Inspection must not turn an unknown database into a partially initialized
	// one. Only effect-bearing commands may create or upgrade the ledger.
	if (!*status && !*check && !*verify && !driftCommand) || *repairDrift != "" {
		ensure := func(tx *gorm.DB) error {
			if err := tx.Exec("SET LOCAL lock_timeout = '10s'").Error; err != nil {
				return err
			}
			authority := utils.CheckLocalPreparationAuthority
			if *localSchema {
				authority = func(tx *gorm.DB) error {
					applied, err := appliedVersions(tx)
					if err != nil {
						return err
					}
					if err := verifyAppliedChecksums(files, applied); err != nil {
						return err
					}
					pending, err := selectMigrations(files, applied, true, nil)
					if err != nil {
						return err
					}
					return utils.CheckLocalSchemaPreparationAuthority(tx, localMigrationIdentities(pending)...)
				}
			}
			if err := authority(tx); err != nil {
				return err
			}
			return ensureLedger(tx)
		}
		if err := db.Transaction(ensure); err != nil {
			log.Fatalf("ensure migration ledger: %v", err)
		}
	}

	applied, err := appliedVersions(db)
	if err != nil {
		log.Fatalf("read migration ledger: %v", err)
	}
	if driftCommand {
		target := *inspectDrift
		if *repairDrift != "" {
			target = *repairDrift
		}
		file, record, issues, err := inspectAppliedChecksumDrift(db, files, applied, target)
		if err != nil {
			log.Fatalf("inspect migration checksum drift: %v", err)
		}
		log.Printf("Checksum drift confirmed for %s", file.Version)
		log.Printf("Recorded checksum: %s", record.Checksum)
		log.Printf("Canonical checksum: %s", file.Checksum)
		if len(issues) == 0 {
			log.Printf("Live schema satisfies all supported postconditions.")
		} else {
			log.Printf("Live schema is missing %d supported postcondition(s): %s", len(issues), strings.Join(issues, ", "))
		}
		if *repairDrift == "" {
			if os.Getenv("WAHB_MANAGED_ENV") == "1" {
				if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"file": file.Version, "recorded_checksum": record.Checksum, "canonical_checksum": file.Checksum, "postcondition_issues": issues}); err != nil {
					log.Fatal(err)
				}
			}
			return
		}
		if err := repairAppliedChecksumDrift(db, file, *expectedChecksum, *repairReason, *repairAck); err != nil {
			log.Fatalf("repair migration checksum drift: %v", err)
		}
		log.Printf("Repaired checksum drift for %s; previous checksum is preserved in audit_logs.", file.Version)
		return
	}
	if err := verifyAppliedChecksums(files, applied); err != nil {
		log.Fatalf("migration ledger checksum verification failed: %v", err)
	}

	if *status {
		printStatus(files, applied)
		return
	}
	if *verify {
		pending, err := selectMigrations(files, applied, true, nil)
		if err != nil {
			log.Fatal(err)
		}
		if len(pending) != 0 {
			log.Fatalf("migration ledger is incomplete: %d pending migration(s)", len(pending))
		}
		log.Printf("Migration ledger verification passed for %d canonical migration(s).", len(files))
		return
	}
	if *check {
		pending, err := selectMigrations(files, applied, true, nil)
		if err != nil {
			log.Fatal(err)
		}
		if err := requireLargeTableMigrationSafety(pending); err != nil {
			log.Fatalf("migration safety check failed: %v", err)
		}
		_, blockedAt, err := migrationsBeforeDestructiveBoundary(pending)
		if err != nil {
			log.Fatal(err)
		}
		if blockedAt != "" {
			log.Printf("Destructive boundary: %s (normal apply will stop before it)", blockedAt)
		}
		log.Printf("Migration safety check passed for %d pending migration(s).", len(pending))
		return
	}
	if *baseline != "" {
		if err := baselineThrough(db, files, applied, *baseline); err != nil {
			log.Fatalf("baseline migrations: %v", err)
		}
		return
	}

	selected, err := selectMigrations(files, applied, *applyAll, flag.Args())
	if err != nil {
		log.Fatal(err)
	}
	blockedAt := ""
	if *applyAll && !*allowDestructive {
		selected, blockedAt, err = migrationsBeforeDestructiveBoundary(selected)
		if err != nil {
			log.Fatal(err)
		}
	}
	if len(selected) == 0 {
		if blockedAt != "" {
			log.Fatalf("next pending migration %s is destructive; review it and re-run with --allow-destructive when its own readiness guards are satisfied", blockedAt)
		}
		log.Println("No migrations to apply.")
		return
	}
	if *bootstrapEmpty {
		if err := requireEmptyBootstrap(db); err != nil {
			log.Fatal(err)
		}
	}
	if err := requireLargeTableMigrationSafety(selected); err != nil && !*bootstrapEmpty {
		log.Fatalf("migration safety check failed: %v", err)
	}
	if err := requireDestructiveApproval(selected, *allowDestructive); err != nil {
		log.Fatal(err)
	}

	for _, file := range selected {
		if record, exists := applied[file.Version]; exists {
			returnFatalApplied(file, record)
		}
		if err := applyMigrationMode(db, file, *localSchema); err != nil {
			log.Fatalf("apply %s: %v", file.Version, err)
		}
		log.Printf("Applied %s", file.Version)
	}
	if *bootstrapEmpty {
		if err := activateEmptyBootstrapContentStages(db); err != nil {
			log.Fatalf("activate empty-bootstrap content stages: %v", err)
		}
		log.Printf("Activated durable content-stage and source-run execution for the empty bootstrap.")
	}
	if blockedAt != "" {
		log.Printf("Stopped before destructive migration %s; safe preceding migrations were applied. Re-run with --allow-destructive only after reviewing that migration and satisfying its readiness guards.", blockedAt)
	}
}

// An explicitly acknowledged empty bootstrap has no compatibility traffic to
// shadow. Leaving its lanes in legacy mode strands every newly admitted durable
// request: workers are forbidden to claim it, while no legacy pipeline exists
// to produce the artifacts that shadow verification would observe.
func activateEmptyBootstrapContentStages(db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := utils.CheckLocalPreparationAuthority(tx); err != nil {
			return err
		}
		for _, table := range []string{"content_items", "content_sources", "source_run_requests"} {
			var count int64
			if err := tx.Table(table).Count(&count).Error; err != nil {
				return fmt.Errorf("count %s before durable activation: %w", table, err)
			}
			if count != 0 {
				return fmt.Errorf("empty-bootstrap durable activation refused: %s contains %d row(s)", table, count)
			}
		}
		now := time.Now().UTC()
		for _, lane := range []string{"news", "pods"} {
			sum := sha256.Sum256([]byte("content-stage/v1|empty-bootstrap|default|" + lane))
			if err := tx.Exec(`UPDATE content_stage_cutovers
				SET mode='durable_required', protocol_version='content-stage/v1', promoted_by='cms-migrate-empty-bootstrap',
				    promoted_at=?, verification_digest=?, updated_at=?
				WHERE tenant_id='default' AND lane=? AND mode='legacy'`, now, hex.EncodeToString(sum[:]), now, lane).Error; err != nil {
				return fmt.Errorf("activate %s content-stage lane: %w", lane, err)
			}
		}

		// This is the explicit, empty-database bootstrap only. No compatibility
		// work exists to shadow; a source imported later must be runnable without
		// silently promoting authority during source creation or normal startup.
		var epoch string
		if err := tx.Raw("SELECT epoch FROM source_run_admission_protocol WHERE protocol_key='source-run/v1' FOR UPDATE").Row().Scan(&epoch); err != nil {
			return fmt.Errorf("read empty-bootstrap source admission: %w", err)
		}
		if epoch != "compatibility" && epoch != "durable_required" {
			return fmt.Errorf("unsupported empty-bootstrap source admission epoch")
		}
		if epoch == "compatibility" {
			if err := tx.Exec(`UPDATE source_run_admission_protocol SET epoch='durable_required',version=version+1,
                activated_at=?,activated_by='cms-migrate-empty-bootstrap',build='cms-migrate-empty-bootstrap',updated_at=?
                WHERE protocol_key='source-run/v1' AND epoch='compatibility'`, now, now).Error; err != nil {
				return err
			}
		}
		for _, lane := range []string{"news", "media"} {
			if err := tx.Exec(`INSERT INTO source_run_admission_cutovers(tenant_id,lane,mode,protocol,version,activated_at,activated_by)
                VALUES('default',?,'durable','source-run/v1',1,?,'cms-migrate-empty-bootstrap')
                ON CONFLICT(tenant_id,lane) DO UPDATE SET mode='durable',protocol='source-run/v1',
                version=GREATEST(source_run_admission_cutovers.version,1),
                activated_at=COALESCE(source_run_admission_cutovers.activated_at,EXCLUDED.activated_at),
                activated_by=COALESCE(source_run_admission_cutovers.activated_by,EXCLUDED.activated_by)
                WHERE source_run_admission_cutovers.mode<>'durable' OR source_run_admission_cutovers.protocol<>'source-run/v1'`, lane, now).Error; err != nil {
				return err
			}
		}
		if epoch == "compatibility" {
			proof := sha256.Sum256([]byte("source-run/v1|empty-bootstrap|default|news|media"))
			if err := tx.Exec(`INSERT INTO source_run_cutover_audit_events(event_type,from_epoch,to_epoch,verification_digest,actor,payload,occurred_at)
                VALUES('empty_bootstrap_activated','compatibility','durable_required',?,'cms-migrate-empty-bootstrap',
                '{"schema_version":"source-run/v1","active_lanes":["default:news","default:media"],"empty_database_verified":true}'::jsonb,?)`, hex.EncodeToString(proof[:]), now).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

const disposableBootstrapMarker = "I_UNDERSTAND_THIS_DATABASE_IS_DISPOSABLE"
const neonBootstrapMarker = "I_UNDERSTAND_THIS_NEON_DATABASE_IS_EMPTY"

// requireEmptyBootstrap is deliberately stricter than the normal migration
// guard. It exists only to replay historical migrations into a new empty local
// fixture or an exactly identified empty Neon database whose old files predate
// the large-table safety marker.
func requireEmptyBootstrap(db *gorm.DB) error {
	if err := validateEmptyBootstrapTarget(); err != nil {
		return err
	}
	var tables []string
	if err := db.Raw("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename <> 'cms_schema_migrations' ORDER BY tablename").Scan(&tables).Error; err != nil {
		return fmt.Errorf("inspect bootstrap schema: %w", err)
	}
	var ledgerRows int64
	if err := db.Table("cms_schema_migrations").Count(&ledgerRows).Error; err != nil {
		return fmt.Errorf("inspect bootstrap migration ledger: %w", err)
	}
	if ledgerRows == 0 {
		if len(tables) > 0 {
			return fmt.Errorf("--bootstrap-empty refused: unledgered public tables exist (%s)", strings.Join(tables, ", "))
		}
		return nil
	}
	// A canonical bootstrap may be resumed after a transactional migration
	// failure. Checksum verification has already validated every ledger row;
	// core ingest tables must still contain no user or source data.
	for _, table := range []string{"content_items", "content_sources"} {
		var exists bool
		if err := db.Raw("SELECT to_regclass(?) IS NOT NULL", "public."+table).Scan(&exists).Error; err != nil {
			return fmt.Errorf("inspect bootstrap table %s: %w", table, err)
		}
		if !exists {
			continue
		}
		var count int64
		if err := db.Table(table).Count(&count).Error; err != nil {
			return fmt.Errorf("count bootstrap table %s: %w", table, err)
		}
		if count != 0 {
			return fmt.Errorf("--bootstrap-empty refused: %s contains %d row(s)", table, count)
		}
	}
	return nil
}

const genericBootstrapMarker = "I_UNDERSTAND_THIS_DATABASE_IS_EMPTY"

func validateEmptyBootstrapTarget() error {
	raw := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return fmt.Errorf("--bootstrap-empty requires a PostgreSQL DATABASE_URL")
	}
	host := strings.ToLower(u.Hostname())
	database := strings.TrimPrefix(u.Path, "/")
	if os.Getenv("CMS_MIGRATION_BOOTSTRAP_EMPTY") == genericBootstrapMarker {
		expectedHost := strings.ToLower(strings.TrimSpace(os.Getenv("CMS_MIGRATION_BOOTSTRAP_EXPECTED_HOST")))
		expectedDatabase := strings.TrimSpace(os.Getenv("CMS_MIGRATION_BOOTSTRAP_EXPECTED_DATABASE"))
		if expectedHost == "" || expectedDatabase == "" {
			return fmt.Errorf("--bootstrap-empty requires CMS_MIGRATION_BOOTSTRAP_EXPECTED_HOST and CMS_MIGRATION_BOOTSTRAP_EXPECTED_DATABASE")
		}
		if host != expectedHost || database != expectedDatabase {
			return fmt.Errorf("--bootstrap-empty target does not match the explicitly expected host/database")
		}
		return nil
	}
	if host == "localhost" || host == "127.0.0.1" || host == "::1" {
		if os.Getenv("CMS_MIGRATION_BOOTSTRAP_DISPOSABLE") != disposableBootstrapMarker {
			return fmt.Errorf("--bootstrap-empty requires CMS_MIGRATION_BOOTSTRAP_DISPOSABLE=%s for localhost", disposableBootstrapMarker)
		}
		if !strings.HasPrefix(database, "wahb_cms_test_") {
			return fmt.Errorf("--bootstrap-empty requires a local database named wahb_cms_test_<suffix>")
		}
		return nil
	}
	if !strings.HasSuffix(host, ".neon.tech") {
		return fmt.Errorf("--bootstrap-empty requires CMS_MIGRATION_BOOTSTRAP_EMPTY=%s plus expected host/database", genericBootstrapMarker)
	}
	if os.Getenv("CMS_MIGRATION_BOOTSTRAP_NEON") != neonBootstrapMarker {
		return fmt.Errorf("--bootstrap-empty on Neon requires CMS_MIGRATION_BOOTSTRAP_NEON=%s", neonBootstrapMarker)
	}
	expectedHost := strings.ToLower(strings.TrimSpace(os.Getenv("CMS_MIGRATION_BOOTSTRAP_EXPECTED_HOST")))
	expectedDatabase := strings.TrimSpace(os.Getenv("CMS_MIGRATION_BOOTSTRAP_EXPECTED_DATABASE"))
	if expectedHost == "" || expectedDatabase == "" {
		return fmt.Errorf("--bootstrap-empty on Neon requires CMS_MIGRATION_BOOTSTRAP_EXPECTED_HOST and CMS_MIGRATION_BOOTSTRAP_EXPECTED_DATABASE")
	}
	if host != expectedHost || database != expectedDatabase {
		return fmt.Errorf("--bootstrap-empty target does not match the explicitly expected Neon host/database")
	}
	return nil
}

var destructiveSQL = regexp.MustCompile(`(?im)^\s*(DROP\s+TABLE|ALTER\s+TABLE\b.*\bDROP\s+COLUMN|TRUNCATE\b|DELETE\s+FROM\b)`)
var largeTableUpdateSQL = regexp.MustCompile(`(?im)^\s*UPDATE\s+(?:ONLY\s+)?(?:(?:"?public"?)\.)?"?(content_items|stories)"?\b`)
var largeTableSafetyMarker = regexp.MustCompile(`(?im)^\s*--\s*wahb:large-table-backfill:\s*(bounded|operator-maintenance)\s*$`)

// content_items and stories are live, high-volume tables. Rewriting every row
// in either table can exceed hosted Postgres statement limits and amplify WAL
// and storage. A pending migration that updates one of these tables must carry
// an explicit safety classification after its predicate/batching strategy has
// been reviewed. Applied historical files are checksum-verified but not
// retroactively linted.
func requireLargeTableMigrationSafety(files []migrationFile) error {
	for _, file := range files {
		sql, err := os.ReadFile(file.Path)
		if err != nil {
			return err
		}
		matches := largeTableUpdateSQL.FindSubmatch(sql)
		if len(matches) == 0 || largeTableSafetyMarker.Match(sql) {
			continue
		}
		return fmt.Errorf(
			"%s updates large live table %s without a reviewed safety classification; avoid whole-table rewrites, use compatibility semantics or bounded indexed batches, then add exactly one of \"-- wahb:large-table-backfill: bounded\" or \"-- wahb:large-table-backfill: operator-maintenance\"",
			file.Version,
			string(matches[1]),
		)
	}
	return nil
}

func localMigrationIdentities(files []migrationFile) []utils.LocalMigration {
	result := make([]utils.LocalMigration, 0, len(files))
	for _, file := range files {
		result = append(result, utils.LocalMigration{Version: file.Version, Checksum: file.Checksum})
	}
	return result
}

func migrationIsDestructive(file migrationFile) (bool, error) {
	sql, err := os.ReadFile(file.Path)
	if err != nil {
		return false, err
	}
	// The qualified reset foundations install deletion trigger functions. They
	// execute no content deletion; exact bytes are required for this exception.
	sum := sha256.Sum256(sql)
	if utils.QualifiedDeletionDefinitions(file.Version, hex.EncodeToString(sum[:])) {
		return false, nil
	}
	return destructiveSQL.Match(sql), nil
}

// Normal --all execution advances only through the safe ordered prefix. It
// never skips over a destructive migration because later migrations may depend
// on the destructive schema transition. This lets operators use the wrapper
// script for ordinary progress without granting premature destructive approval.
func migrationsBeforeDestructiveBoundary(files []migrationFile) ([]migrationFile, string, error) {
	for i, file := range files {
		destructive, err := migrationIsDestructive(file)
		if err != nil {
			return nil, "", err
		}
		if destructive {
			return files[:i], file.Version, nil
		}
	}
	return files, "", nil
}

func requireDestructiveApproval(files []migrationFile, allowed bool) error {
	destructive := make([]string, 0)
	for _, file := range files {
		isDestructive, err := migrationIsDestructive(file)
		if err != nil {
			return err
		}
		if isDestructive {
			destructive = append(destructive, file.Version)
		}
	}
	if len(destructive) > 0 && !allowed {
		return fmt.Errorf("refusing destructive migration(s): %s; review them and re-run with --allow-destructive", strings.Join(destructive, ", "))
	}
	return nil
}

func verifyAppliedChecksums(files []migrationFile, applied map[string]migrationRecord) error {
	byVersion := make(map[string]migrationFile, len(files))
	for _, file := range files {
		byVersion[file.Version] = file
	}
	for version, record := range applied {
		file, exists := byVersion[version]
		if !exists {
			return fmt.Errorf("ledger contains migration %q missing from migrations/", version)
		}
		if record.Checksum != "" && record.Checksum != file.Checksum {
			return fmt.Errorf("migration %q checksum differs from its immutable ledger record", version)
		}
	}
	return nil
}

func inspectAppliedChecksumDrift(db *gorm.DB, files []migrationFile, applied map[string]migrationRecord, requested string) (migrationFile, migrationRecord, []string, error) {
	requested = strings.TrimSpace(requested)
	if requested != atomizationReliabilityMigration && requested != strings.TrimSuffix(atomizationReliabilityMigration, ".sql") {
		return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("checksum recovery is supported only for %s", atomizationReliabilityMigration)
	}
	var file migrationFile
	found := false
	for _, candidate := range files {
		if candidate.Version == atomizationReliabilityMigration {
			file = candidate
			found = true
			break
		}
	}
	if !found {
		return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("canonical migration %s is missing", atomizationReliabilityMigration)
	}
	record, ok := applied[file.Version]
	if !ok {
		return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("migration %s is not recorded as applied; use the normal apply workflow", file.Version)
	}
	if record.Checksum == "" {
		return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("migration %s has no recorded checksum; checksum drift repair is not applicable", file.Version)
	}
	if record.Checksum == file.Checksum {
		return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("migration %s is not drifted", file.Version)
	}
	for version, other := range applied {
		if version == file.Version {
			continue
		}
		matched := false
		for _, candidate := range files {
			if candidate.Version != version {
				continue
			}
			matched = true
			if other.Checksum != "" && other.Checksum != candidate.Checksum {
				return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("unrelated migration %s is also drifted", version)
			}
			break
		}
		if !matched {
			return migrationFile{}, migrationRecord{}, nil, fmt.Errorf("ledger contains unrelated migration %s missing from migrations/", version)
		}
	}
	issues, err := atomizationReliabilitySchemaIssues(db)
	return file, record, issues, err
}

type requiredMigrationColumn struct {
	tableName string
	column    string
	dataType  string
}

func atomizationReliabilitySchemaIssues(db *gorm.DB) ([]string, error) {
	requiredColumns := []requiredMigrationColumn{
		{"media_artifact_manifests", "unit_fence_token", "uuid"},
		{"media_artifact_manifests", "outer_fence_token", "uuid"},
		{"atomization_generations", "content_stage_request_id", "uuid"},
		{"atomization_generations", "processing_generation", "bigint"},
		{"atomization_generations", "plan", "jsonb"},
		{"atomization_chapter_units", "effect_started_at", "timestamp with time zone"},
		{"transcription_segment_units", "effect_started_at", "timestamp with time zone"},
		{"pods_episode_execution_slot", "singleton", "boolean"},
		{"pods_episode_execution_slot", "processing_generation", "bigint"},
		{"pods_episode_dispositions", "root_content_item_id", "uuid"},
		{"pods_episode_dispositions", "disposition", "character varying"},
	}
	issues := make([]string, 0)
	for _, required := range requiredColumns {
		var exists bool
		if err := db.Raw(`SELECT EXISTS (
			SELECT 1 FROM information_schema.columns
			WHERE table_schema='public' AND table_name=? AND column_name=? AND data_type=?
		)`, required.tableName, required.column, required.dataType).Scan(&exists).Error; err != nil {
			return nil, fmt.Errorf("inspect %s.%s: %w", required.tableName, required.column, err)
		}
		if !exists {
			issues = append(issues, required.tableName+"."+required.column)
		}
	}
	for _, required := range []struct{ tableName, constraint string }{
		{"media_artifact_manifests", "atomization_manifest_nested_authority"},
		{"media_artifact_manifests", "nested_manifest_fence_shape"},
	} {
		var exists bool
		if err := db.Raw(`SELECT EXISTS (
			SELECT 1 FROM pg_constraint
			WHERE conname=? AND conrelid=to_regclass('public.' || ?)
		)`, required.constraint, required.tableName).Scan(&exists).Error; err != nil {
			return nil, fmt.Errorf("inspect constraint %s: %w", required.constraint, err)
		}
		if !exists {
			issues = append(issues, "constraint "+required.constraint)
		}
	}
	for _, index := range []string{"atomization_generation_stage_identity"} {
		var exists bool
		if err := db.Raw(`SELECT to_regclass('public.' || ?) IS NOT NULL`, index).Scan(&exists).Error; err != nil {
			return nil, fmt.Errorf("inspect index %s: %w", index, err)
		}
		if !exists {
			issues = append(issues, "index "+index)
		}
	}
	var auditLogsExists bool
	if err := db.Raw(`SELECT to_regclass('public.audit_logs') IS NOT NULL`).Scan(&auditLogsExists).Error; err != nil {
		return nil, fmt.Errorf("inspect audit_logs: %w", err)
	}
	if !auditLogsExists {
		issues = append(issues, "audit_logs prerequisite")
	}
	sort.Strings(issues)
	return issues, nil
}

func repairAppliedChecksumDrift(db *gorm.DB, file migrationFile, expectedChecksum, reason, acknowledgement string) error {
	if file.Version != atomizationReliabilityMigration {
		return fmt.Errorf("checksum recovery is supported only for %s", atomizationReliabilityMigration)
	}
	expectedChecksum = strings.ToLower(strings.TrimSpace(expectedChecksum))
	if len(expectedChecksum) != 64 {
		return fmt.Errorf("--expected-recorded-checksum must be the exact 64-character checksum printed by inspection")
	}
	if _, err := hex.DecodeString(expectedChecksum); err != nil {
		return fmt.Errorf("--expected-recorded-checksum is not hexadecimal")
	}
	reason = strings.TrimSpace(reason)
	if len(reason) < 12 {
		return fmt.Errorf("--repair-reason must contain an audit explanation of at least 12 characters")
	}
	if acknowledgement != checksumRepairAcknowledgement {
		return fmt.Errorf("--acknowledge-checksum-repair must equal %s", checksumRepairAcknowledgement)
	}
	if destructive, err := migrationIsDestructive(file); err != nil {
		return err
	} else if destructive {
		return fmt.Errorf("refusing checksum repair because %s contains destructive SQL", file.Version)
	}
	if err := requireLargeTableMigrationSafety([]migrationFile{file}); err != nil {
		return err
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if err := utils.CheckLocalPreparationAuthority(tx); err != nil {
			return err
		}
		if err := tx.Exec("SET LOCAL lock_timeout = '10s'").Error; err != nil {
			return err
		}
		if err := tx.Exec("SELECT pg_advisory_xact_lock(?)", int64(20260908120000)).Error; err != nil {
			return fmt.Errorf("acquire migration repair lock: %w", err)
		}
		var locked struct {
			Checksum      string
			ExecutionMode string
		}
		result := tx.Raw(`SELECT COALESCE(checksum_sha256, '') AS checksum, execution_mode
			FROM cms_schema_migrations WHERE version=? FOR UPDATE`, file.Version).Scan(&locked)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return fmt.Errorf("ledger row for %s disappeared during repair", file.Version)
		}
		if locked.Checksum != expectedChecksum {
			return fmt.Errorf("recorded checksum changed: expected %s, found %s", expectedChecksum, locked.Checksum)
		}
		if locked.Checksum == file.Checksum {
			return fmt.Errorf("migration %s no longer has checksum drift", file.Version)
		}
		issues, err := atomizationReliabilitySchemaIssues(tx)
		if err != nil {
			return err
		}
		if err := repairAtomizationReliabilitySchema(tx, issues); err != nil {
			return err
		}
		issues, err = atomizationReliabilitySchemaIssues(tx)
		if err != nil {
			return err
		}
		if len(issues) != 0 {
			return fmt.Errorf("schema postcondition verification failed after additive replay: %s", strings.Join(issues, ", "))
		}
		payload, err := json.Marshal(map[string]string{
			"migration":               file.Version,
			"previous_checksum":       locked.Checksum,
			"canonical_checksum":      file.Checksum,
			"previous_execution_mode": locked.ExecutionMode,
			"reason":                  reason,
		})
		if err != nil {
			return err
		}
		if err := tx.Exec(`INSERT INTO audit_logs
			(tenant_id, user_id, user_email, action, target_service, target_resource, status, payload)
			VALUES ('default', 'cms-migrate', 'cms-migrate@local', 'migration_checksum_repair', 'cms', ?, 'success', ?::jsonb)`, file.Version, string(payload)).Error; err != nil {
			return fmt.Errorf("write checksum repair audit: %w", err)
		}
		updated := tx.Exec(`UPDATE cms_schema_migrations
			SET checksum_sha256=?, execution_mode='checksum_repaired'
			WHERE version=? AND checksum_sha256=?`, file.Checksum, file.Version, expectedChecksum)
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected != 1 {
			return fmt.Errorf("checksum repair lost its compare-and-swap fence")
		}
		return nil
	})
}

func repairAtomizationReliabilitySchema(tx *gorm.DB, issues []string) error {
	for _, issue := range issues {
		switch issue {
		case "transcription_segment_units.effect_started_at":
			if err := tx.Exec(`ALTER TABLE transcription_segment_units
				ADD COLUMN IF NOT EXISTS effect_started_at TIMESTAMPTZ`).Error; err != nil {
				return migrationExecutionError(err)
			}
		case "constraint nested_manifest_fence_shape":
			if err := tx.Exec(`DO $$
			BEGIN
			  IF NOT EXISTS (
			    SELECT 1 FROM pg_constraint
			    WHERE conname='nested_manifest_fence_shape'
			      AND conrelid='public.media_artifact_manifests'::regclass
			  ) THEN
			    ALTER TABLE media_artifact_manifests ADD CONSTRAINT nested_manifest_fence_shape
			      CHECK (transcription_segment_unit_id IS NULL OR
			        (transcription_generation_id IS NOT NULL AND content_item_id IS NOT NULL
			         AND attempt_id IS NOT NULL AND unit_fence_token IS NOT NULL AND outer_fence_token IS NOT NULL)) NOT VALID;
			  END IF;
			END $$`).Error; err != nil {
				return migrationExecutionError(err)
			}
		default:
			return fmt.Errorf("automatic repair refuses unsupported missing postcondition %q", issue)
		}
	}
	return nil
}

func returnFatalApplied(file migrationFile, record migrationRecord) {
	log.Fatalf("refusing to replay applied migration %s (recorded checksum %s)", file.Version, record.Checksum)
}

func ensureLedger(db *gorm.DB) error {
	if err := db.Exec(ledgerTableDDL).Error; err != nil {
		return err
	}
	return db.Exec(`
ALTER TABLE cms_schema_migrations
    ADD COLUMN IF NOT EXISTS checksum_sha256 varchar(64),
    ADD COLUMN IF NOT EXISTS execution_mode varchar(32) NOT NULL DEFAULT 'legacy'
`).Error
}

func listMigrationFiles(dir string) ([]migrationFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	files := make([]migrationFile, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !timestampedMigrationName.MatchString(entry.Name()) {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(string(contents)) == "" {
			return nil, fmt.Errorf("migration %q is empty", entry.Name())
		}
		sum := sha256.Sum256(contents)
		files = append(files, migrationFile{
			Version:  entry.Name(),
			Path:     filepath.Join(dir, entry.Name()),
			Checksum: hex.EncodeToString(sum[:]),
		})
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].Version < files[j].Version
	})
	return files, nil
}

type migrationRecord struct {
	AppliedAt time.Time
	Checksum  string
}

func baselineThrough(db *gorm.DB, files []migrationFile, applied map[string]migrationRecord, through string) error {
	through = strings.TrimSuffix(through, ".sql")
	matched := false
	selected := make([]migrationFile, 0)
	for _, file := range files {
		version := strings.TrimSuffix(file.Version, ".sql")
		if version > through {
			break
		}
		selected = append(selected, file)
		if version == through {
			matched = true
		}
	}
	if !matched {
		return fmt.Errorf("baseline version %q not found in migrations/", through)
	}

	return db.Transaction(func(tx *gorm.DB) error {
		for _, file := range selected {
			if _, ok := applied[file.Version]; ok {
				continue
			}
			if err := tx.Exec(
				"INSERT INTO cms_schema_migrations (version, applied_at, checksum_sha256, execution_mode) VALUES (?, now(), ?, 'adopted') ON CONFLICT (version) DO NOTHING",
				file.Version, file.Checksum,
			).Error; err != nil {
				return err
			}
			log.Printf("Baselined %s", file.Version)
		}
		return nil
	})
}

func appliedVersions(db *gorm.DB) (map[string]migrationRecord, error) {
	var ledgerExists bool
	if err := db.Raw("SELECT to_regclass('public.cms_schema_migrations') IS NOT NULL").Scan(&ledgerExists).Error; err != nil {
		return nil, err
	}
	if !ledgerExists {
		return map[string]migrationRecord{}, nil
	}
	// Historical ledgers may predate checksums. Read their evidence without
	// altering the ledger before authority checks have completed.
	var hasChecksum bool
	if err := db.Raw("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name='cms_schema_migrations' AND column_name='checksum_sha256')").Scan(&hasChecksum).Error; err != nil {
		return nil, err
	}
	checksumExpression := "''"
	if hasChecksum {
		checksumExpression = "COALESCE(checksum_sha256, '')"
	}
	rows, err := db.Raw("SELECT version, applied_at, " + checksumExpression + " FROM cms_schema_migrations").Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	applied := make(map[string]migrationRecord)
	for rows.Next() {
		var version string
		var appliedAt time.Time
		var checksum string
		if err := rows.Scan(&version, &appliedAt, &checksum); err != nil {
			return nil, err
		}
		applied[version] = migrationRecord{AppliedAt: appliedAt, Checksum: checksum}
	}
	return applied, rows.Err()
}

func printStatus(files []migrationFile, applied map[string]migrationRecord) {
	for _, file := range files {
		if record, ok := applied[file.Version]; ok {
			if record.Checksum != "" && record.Checksum != file.Checksum {
				fmt.Printf("drifted  %s\n", file.Version)
				continue
			}
			fmt.Printf("applied  %s  %s\n", file.Version, record.AppliedAt.Format(time.RFC3339))
			continue
		}
		fmt.Printf("pending  %s\n", file.Version)
	}
}

func selectMigrations(files []migrationFile, applied map[string]migrationRecord, applyAll bool, requested []string) ([]migrationFile, error) {
	if applyAll {
		selected := make([]migrationFile, 0)
		for _, file := range files {
			if _, ok := applied[file.Version]; !ok {
				selected = append(selected, file)
			}
		}
		return selected, nil
	}

	byVersion := make(map[string]migrationFile, len(files))
	for _, file := range files {
		byVersion[file.Version] = file
		byVersion[strings.TrimSuffix(file.Version, ".sql")] = file
	}

	selected := make([]migrationFile, 0, len(requested))
	for _, name := range requested {
		file, ok := byVersion[name]
		if !ok {
			return nil, fmt.Errorf("migration %q not found in migrations/", name)
		}
		if _, alreadyApplied := applied[file.Version]; alreadyApplied {
			return nil, fmt.Errorf("migration %q is already applied and cannot be replayed", name)
		}
		selected = append(selected, file)
	}
	sort.Slice(selected, func(i, j int) bool {
		return selected[i].Version < selected[j].Version
	})
	return selected, nil
}

func applyMigration(db *gorm.DB, file migrationFile) error {
	return applyMigrationMode(db, file, false)
}
func applyMigrationMode(db *gorm.DB, file migrationFile, localSchema bool) error {
	sqlBytes, err := os.ReadFile(file.Path)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(sqlBytes)
	if hex.EncodeToString(sum[:]) != file.Checksum {
		return errors.New("migration bytes changed after selection")
	}
	sql := strings.TrimSpace(string(sqlBytes))
	if sql == "" {
		return errors.New("migration file is empty")
	}
	_, legacy := legacyTransactionalMigrations[file.Version]
	if regexp.MustCompile(`(?im)^\s*(BEGIN|COMMIT|ROLLBACK)\s*;`).MatchString(sql) && !legacy {
		return errors.New("migration contains top-level transaction control; legacy migrations must be adopted through the audited baseline command")
	}
	if legacy {
		if os.Getenv("WAHB_LOCAL_PREPARATION") == "1" && os.Getenv("WAHB_PREPARATION_EMPTY") != "1" {
			return errors.New("self-transactional historical migration requires explicit owner recovery; replay is unavailable in managed preparation")
		}
		managed := os.Getenv("WAHB_LOCAL_PREPARATION") == "1"
		if managed {
			if err := db.Transaction(func(tx *gorm.DB) error { return utils.CheckLocalPreparationAuthority(tx) }); err != nil {
				return err
			}
			if err := journalLegacy(file, "started"); err != nil {
				return err
			}
		}
		if err := db.Exec(sql).Error; err != nil {
			return migrationExecutionError(err)
		}
		if err := db.Exec("INSERT INTO cms_schema_migrations (version, applied_at, checksum_sha256, execution_mode) VALUES (?, now(), ?, 'legacy')", file.Version, file.Checksum).Error; err != nil {
			return err
		}
		if managed {
			return journalLegacy(file, "recorded")
		}
		return nil
	}

	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL lock_timeout = '10s'").Error; err != nil {
			return err
		}
		authority := utils.CheckLocalPreparationAuthority
		if localSchema {
			authority = func(tx *gorm.DB) error {
				return utils.CheckLocalSchemaMigrationAuthority(tx, file.Version, file.Checksum)
			}
		}
		if err := authority(tx); err != nil {
			return err
		}
		if err := tx.Exec(sql).Error; err != nil {
			return migrationExecutionError(err)
		}
		return tx.Exec(
			"INSERT INTO cms_schema_migrations (version, applied_at, checksum_sha256, execution_mode) VALUES (?, now(), ?, 'runner')",
			file.Version, file.Checksum,
		).Error
	})
}

func migrationExecutionError(err error) error {
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "statement timeout") || strings.Contains(message, "sqlstate 57014") {
		return fmt.Errorf("migration statement timed out; do not rewrite a large live table in one statement—use compatibility semantics or bounded indexed batches: %w", err)
	}
	if strings.Contains(message, "lock timeout") || strings.Contains(message, "sqlstate 55p03") {
		return fmt.Errorf("migration could not acquire a database lock within 10 seconds; retry during lower traffic or use an online-safe schema transition: %w", err)
	}
	return err
}
