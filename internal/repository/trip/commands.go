package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

func (r *Repository) InsertProcessedCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	ctx, cancel := r.queryContext(ctx, "processed_commands")
	defer cancel()

	const query = `
		INSERT INTO processed_commands (command_id, trip_id)
		VALUES ($1, $2)
		ON CONFLICT (command_id) DO NOTHING`
	tag, err := r.getExecutor(ctx).Exec(ctx, query, commandID, tripID)
	if err != nil {
		return false, fmt.Errorf("insert processed command: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
