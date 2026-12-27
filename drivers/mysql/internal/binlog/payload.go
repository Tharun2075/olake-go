package binlog

import (
	"context"
	"fmt"
	"slices"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// processPayload handles a compressed transaction (binlog_transaction_compression=ON). The server
// writes the whole transaction as one event, so its rows carry the position of that event: positions
// inside the payload do not exist in the binlog and cannot be resumed from.
func (c *Connection) processPayload(ctx context.Context, payload *replication.TransactionPayloadEvent, gtid mysql.GTIDSet, callback abstract.CDCMsgFn) error {
	events, err := c.payloadEvents(payload)
	if err != nil {
		return err
	}
	// Never stop early without an error: CurrentPos is already past the whole transaction.
	for _, ev := range events {
		switch e := ev.Event.(type) {
		case *replication.RowsEvent:
			if err := c.changeFilter.FilterRowsEvent(ctx, e, ev, c.CurrentPos, callback); err != nil {
				return err
			}
		case *replication.QueryEvent:
			c.changeFilter.schema.applyDDL(string(e.Query), string(e.Schema), c.CurrentPos, gtid)
		}
	}
	return nil
}

// payloadEvents returns the events of a compressed transaction. The library decodes them without the
// syncer's TimestampStringLocation, so TIMESTAMP values are decoded again when one is configured.
func (c *Connection) payloadEvents(payload *replication.TransactionPayloadEvent) ([]*replication.BinlogEvent, error) {
	if c.timestampLocation == nil {
		return payload.Events, nil
	}
	if len(c.formatEvent) <= replication.EventHeaderSize+replication.BinlogChecksumLength {
		return nil, fmt.Errorf("%w: received a compressed transaction before the binlog format description", constants.ErrNonRetryable)
	}

	// Events inside a payload have no checksum, whatever the binlog around them uses.
	format := slices.Clone(c.formatEvent)
	format[len(format)-replication.BinlogChecksumLength-1] = replication.BINLOG_CHECKSUM_ALG_OFF

	parser := replication.NewBinlogParser()
	parser.SetTimestampStringLocation(c.timestampLocation)
	if _, err := parser.Parse(format); err != nil {
		return nil, fmt.Errorf("failed to parse binlog format description: %w", err)
	}
	events := make([]*replication.BinlogEvent, 0, len(payload.Events))
	for _, inner := range payload.Events {
		ev, err := parser.Parse(inner.RawData)
		if err != nil {
			return nil, fmt.Errorf("failed to parse %s of a compressed transaction: %w", inner.Header.EventType, err)
		}
		events = append(events, ev)
	}
	return events, nil
}
