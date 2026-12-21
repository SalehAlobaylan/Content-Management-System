package utils

import (
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func cmsDatabaseLogger() gormlogger.Interface {
	output := os.Stdout
	if os.Getenv("WAHB_MANAGED_ENV") == "1" {
		output = os.Stderr
	}
	return gormlogger.New(log.New(output, "", log.LstdFlags), gormlogger.Config{
		SlowThreshold:             200 * time.Millisecond,
		LogLevel:                  gormlogger.Warn,
		IgnoreRecordNotFoundError: true,
		Colorful:                  false,
	})
}

// ConnectDB connects to PostgreSQL using DATABASE_URL environment variable
func ConnectDB() (*gorm.DB, error) {
	// Get connection string from DATABASE_URL (required)
	dsn := getDatabaseURL()

	db, err := gorm.Open(postgres.New(postgres.Config{
		DSN:                  dsn,
		PreferSimpleProtocol: true,
	}), &gorm.Config{Logger: cmsDatabaseLogger()})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, fmt.Errorf("failed to get database connection pool: %w", err)
	}
	// Worker bursts were repeatedly closing connections above Go's two-idle
	// default. Keep a small warm reserve to avoid costly remote reconnects.
	sqlDB.SetMaxIdleConns(8)

	return db, nil
}

// CheckSchemaReadiness performs only read-only checks. Schema creation and
// repair belong to the canonical migration runner, never to service startup.
func CheckSchemaReadiness(db *gorm.DB) error {
	var missing int
	if err := db.Raw(`SELECT COUNT(*) FROM pg_extension WHERE extname IN ('pgcrypto', 'vector')`).Scan(&missing).Error; err != nil {
		return fmt.Errorf("read required extension state: %w", err)
	}
	if missing != 2 {
		return fmt.Errorf("required PostgreSQL extensions pgcrypto and vector are not installed; apply canonical CMS migrations")
	}
	contract, err := ReadDatabaseContract(db, "migrations")
	if err != nil {
		return err
	}
	if contract.EnforcementMode == "enforce" && contract.LedgerState != "verified" {
		return fmt.Errorf("CMS migration ledger is %s; apply and checksum-verify canonical CMS migrations", contract.LedgerState)
	}
	if contract.EnforcementMode == "enforce" && contract.IdentityState != "present" {
		return fmt.Errorf("CMS database identity is %s while enforcement is active; adopt an explicit identity through a canonical migration", contract.IdentityState)
	}
	expectedID := strings.TrimSpace(os.Getenv("CMS_EXPECTED_DATABASE_ID"))
	expectedEpoch := strings.TrimSpace(os.Getenv("CMS_EXPECTED_DATABASE_EPOCH"))
	if contract.EnforcementMode == "enforce" && (expectedID == "" || expectedEpoch == "") {
		return fmt.Errorf("CMS enforce mode requires CMS_EXPECTED_DATABASE_ID and CMS_EXPECTED_DATABASE_EPOCH")
	}
	if expectedID != "" && contract.DatabaseID != expectedID {
		return fmt.Errorf("CMS database identity mismatch: expected %s, observed %s", expectedID, contract.DatabaseID)
	}
	if expectedEpoch != "" && fmt.Sprintf("%d", contract.Epoch) != expectedEpoch {
		return fmt.Errorf("CMS database epoch mismatch: expected %s, observed %d", expectedEpoch, contract.Epoch)
	}
	return nil
}

// getDatabaseURL returns the database connection string from DATABASE_URL
// This is the only supported method for database configuration
func getDatabaseURL() string {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		panic("DATABASE_URL environment variable is required but not set")
	}
	return databaseURL
}
