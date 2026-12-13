package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"

	"tidepool/internal/errors"
)

type postgresRecordImageSources struct {
	db *sql.DB
}

// NewRecordImageSources returns the Postgres-backed RecordImageSources.
func NewRecordImageSources(db *sql.DB) RecordImageSources {
	return &postgresRecordImageSources{db: db}
}

func (s *postgresRecordImageSources) ReplaceTx(ctx context.Context, tx *sql.Tx, did, path string, sources []RecordImageSource) error {
	if tx == nil {
		return errors.NewValidationError("tx", "must not be nil")
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM record_image_sources WHERE did = $1 AND path = $2`, did, path); err != nil {
		return fmt.Errorf("clear image sources of %s/%s: %w", did, path, err)
	}
	// The primary key holds the URL's sha256, not the URL, so a source URL
	// of any length gets its row (a btree entry cannot exceed about 2704
	// bytes).
	for _, source := range sources {
		urlHash := sha256.Sum256([]byte(source.URL))
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO record_image_sources (did, path, cid, source_url, source_url_sha256)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT DO NOTHING`, did, path, source.CID, source.URL, urlHash[:]); err != nil {
			return fmt.Errorf("record image source of %s/%s: %w", did, path, err)
		}
	}
	return nil
}

func (s *postgresRecordImageSources) List(ctx context.Context, did, path string) ([]RecordImageSource, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT cid, source_url
		FROM record_image_sources
		WHERE did = $1 AND path = $2
		ORDER BY cid, source_url`, did, path)
	if err != nil {
		return nil, fmt.Errorf("list image sources of %s/%s: %w", did, path, err)
	}
	defer func() { _ = rows.Close() }()
	var sources []RecordImageSource
	for rows.Next() {
		var source RecordImageSource
		if err := rows.Scan(&source.CID, &source.URL); err != nil {
			return nil, fmt.Errorf("scan image source of %s/%s: %w", did, path, err)
		}
		sources = append(sources, source)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list image sources of %s/%s: %w", did, path, err)
	}
	return sources, nil
}
