package binlog

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/pkg/jdbc"
	"github.com/datazip-inc/olake/types"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/stretchr/testify/require"
)

// The binlog written by MySQL 8.4.7 (row metadata FULL) that these tests replay. It holds five
// transactions, and mysqlbinlog can print it:
//
//	:42 198-534    shop.orders, compressed: insert 1 and 2, update 1, delete 2
//	:43 534-859    shop.orders: insert 3
//	:44 859-1258   shop.docs, PARTIAL_JSON: SET doc = JSON_SET(doc, '$.a', 2)
//	:45 1258-1648  shop.docs, PARTIAL_JSON: SET note = 'b'
//	:46 1648-2050  shop.docs, PARTIAL_JSON: SET doc = '{"n": 1}'
const (
	recordedBinlog     = "testdata/mysql-8.4.7-row-events.binlog"
	recordedBinlogName = "binlog.000004"
	recordedServerUUID = "3f941a75-01d9-11f2-9ddd-580205d18350"
	compressedRowsEnd  = uint32(534)
)

type deliveredRow struct {
	kind string
	id   int32
	pos  uint32
}

func TestConnection_StreamMessages_RecordedBinlog(t *testing.T) {
	compressed := []deliveredRow{
		{"insert", 1, compressedRowsEnd}, {"insert", 2, compressedRowsEnd},
		{"update", 1, compressedRowsEnd}, {"delete", 2, compressedRowsEnd},
	}
	plain := deliveredRow{"insert", 3, 828}
	gtids := func(interval string) *string {
		set := recordedServerUUID + ":" + interval
		return &set
	}

	tests := []struct {
		name string
		// table is the only selected one.
		table string
		// from and to are the saved position and the sync target; the GTID sets select GTID mode,
		// and a target set alone the migration from a file position.
		from, to         uint32
		fromGTID, toGTID *string
		want             []deliveredRow
		wantErr          string
	}{
		{name: "file position, compressed transaction", table: "orders", from: 198, to: 534, want: compressed},
		{name: "file position, compressed then plain transaction", table: "orders", from: 198, to: 859, want: append(compressed[:4:4], plain)},
		{name: "file position, resume after a compressed transaction", table: "orders", from: 534, to: 859, want: []deliveredRow{plain}},
		{name: "file position, compressed transaction of another table", table: "docs", from: 198, to: 534},
		{name: "GTID, compressed transaction", table: "orders", from: 198, to: 534, fromGTID: gtids("1-41"), toGTID: gtids("1-42"), want: compressed},
		{name: "GTID, compressed then plain transaction", table: "orders", from: 198, to: 859, fromGTID: gtids("1-41"), toGTID: gtids("1-43"), want: append(compressed[:4:4], plain)},
		{name: "GTID, resume after a compressed transaction", table: "orders", from: 534, to: 859, fromGTID: gtids("1-42"), toGTID: gtids("1-43"), want: []deliveredRow{plain}},
		{name: "GTID, compressed transaction beyond the recovery target", table: "orders", from: 198, to: 859, fromGTID: gtids("1-41"), toGTID: gtids("1-41:43"), want: []deliveredRow{plain}},
		{name: "migration, compressed transaction after the saved position", table: "orders", from: 198, to: 859, toGTID: gtids("1-43"), want: append(compressed[:4:4], plain)},
		{name: "migration, compressed transaction already synced", table: "orders", from: 534, to: 859, toGTID: gtids("1-43"), want: []deliveredRow{plain}},
		{name: "file position, partial JSON update", table: "docs", from: 859, to: 1258, wantErr: "binlog_row_value_options"},
		{name: "GTID, partial JSON update", table: "docs", from: 859, to: 1258, fromGTID: gtids("1-43"), toGTID: gtids("1-44"), wantErr: "binlog_row_value_options"},
		{name: "partial JSON update of another table", table: "orders", from: 859, to: 1258},
		{name: "PARTIAL_JSON update with complete values", table: "docs", from: 1258, to: 2050, want: []deliveredRow{{"update", 1, 1617}, {"update", 1, 2019}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			primaryKey := types.NewStream(tt.table, "shop", nil).WithPrimaryKey("id").Wrap(0)
			state := Binlog{Position: mysql.Position{Name: recordedBinlogName, Pos: tt.from}, GTIDSet: tt.fromGTID, ServerUUID: recordedServerUUID}
			target := Binlog{Position: mysql.Position{Name: recordedBinlogName, Pos: tt.to}, GTIDSet: tt.toGTID, ServerUUID: recordedServerUUID}
			conn, err := NewConnection(t.Context(), &Config{ServerID: 1001, Host: recordedBinlogServer(t)}, state, []types.StreamInterface{primaryKey}, identityConverter)
			require.NoError(t, err)
			t.Cleanup(conn.Cleanup)

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var got []deliveredRow
			err = conn.StreamMessages(ctx, nil, target, func(_ context.Context, change abstract.CDCChange) error {
				got = append(got, deliveredRow{change.Kind, change.Data["id"].(int32), change.ExtraColumns[CDCBinlogFilePos].(uint32)})
				return nil
			})
			require.NoError(t, ctx.Err(), "the target was never reached")
			if tt.wantErr != "" {
				require.ErrorIs(t, err, constants.ErrNonRetryable)
				require.ErrorContains(t, err, tt.wantErr)
				require.Empty(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
			require.Equal(t, tt.to, conn.CurrentPos.Pos)
			if tt.toGTID != nil {
				require.Equal(t, *tt.toGTID, conn.gtidSet.String())
			}
		})
	}
}

// TIMESTAMP values are rendered in the configured timezone, inside a compressed transaction too.
func TestConnection_StreamMessages_CompressedTimestamps(t *testing.T) {
	defer func(version int) { constants.LoadedStateVersion = version }(constants.LoadedStateVersion)
	constants.LoadedStateVersion = constants.LatestStateVersion

	stream := types.NewStream("orders", "shop", nil).WithPrimaryKey("id").Wrap(0)
	config := &Config{ServerID: 1001, Host: recordedBinlogServer(t), TimestampStringLocation: time.FixedZone("", 19800)}
	conn, err := NewConnection(t.Context(), config, Binlog{Position: mysql.Position{Name: recordedBinlogName, Pos: 198}}, []types.StreamInterface{stream}, identityConverter)
	require.NoError(t, err)
	t.Cleanup(conn.Cleanup)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var got []any
	err = conn.StreamMessages(ctx, nil, Binlog{Position: mysql.Position{Name: recordedBinlogName, Pos: 859}}, func(_ context.Context, change abstract.CDCChange) error {
		got = append(got, change.Data["created"])
		return nil
	})
	require.NoError(t, err)
	want := "2026-07-01 17:30:00"
	require.Equal(t, []any{want, want, want, want, want}, got)
}

// A write that fails inside a compressed transaction fails the stream, so the state is not saved.
func TestConnection_StreamMessages_CompressedCallbackError(t *testing.T) {
	stream := types.NewStream("orders", "shop", nil).WithPrimaryKey("id").Wrap(0)
	conn, err := NewConnection(t.Context(), &Config{ServerID: 1001, Host: recordedBinlogServer(t)}, Binlog{Position: mysql.Position{Name: recordedBinlogName, Pos: 198}}, []types.StreamInterface{stream}, identityConverter)
	require.NoError(t, err)
	t.Cleanup(conn.Cleanup)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	errWrite, calls := errors.New("destination write failed"), 0
	err = conn.StreamMessages(ctx, nil, Binlog{Position: mysql.Position{Name: recordedBinlogName, Pos: 534}}, func(context.Context, abstract.CDCChange) error {
		if calls++; calls == 2 {
			return errWrite
		}
		return nil
	})
	require.ErrorIs(t, err, errWrite)
	require.Equal(t, 2, calls)
}

func TestChangeFilter_RowEventTypes(t *testing.T) {
	row := func(id int64, name any) []any { return []any{id, name, int64(1), int64(3)} }
	single := [][]any{row(1, "a")}
	pair := [][]any{row(1, "a"), row(1, "b")}
	diff := [][]any{row(1, "a"), row(1, &replication.JsonDiff{})}
	tests := []struct {
		eventType replication.EventType
		table     string
		rows      [][]any
		want      []string
		wantErr   string
	}{
		{replication.MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1, "orders", single, []string{"insert"}, ""},
		{replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1, "orders", pair, []string{"update"}, ""},
		{replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1, "orders", single, []string{"delete"}, ""},
		{replication.PARTIAL_UPDATE_ROWS_EVENT, "orders", pair, []string{"update"}, ""},
		{replication.PARTIAL_UPDATE_ROWS_EVENT, "orders", diff, nil, "binlog_row_value_options"},
		{replication.PARTIAL_UPDATE_ROWS_EVENT, "unselected", diff, nil, ""},
		{replication.WRITE_ROWS_EVENTv0, "orders", single, nil, "unsupported row event"},
		{replication.WRITE_ROWS_EVENTv0, "unselected", single, nil, ""},
	}
	for _, tt := range tests {
		t.Run(tt.eventType.String()+" "+tt.table+" "+tt.wantErr, func(t *testing.T) {
			stream := types.NewStream("orders", "shop", nil).WithPrimaryKey("id").Wrap(0)
			filter := NewChangeFilter(nil, Binlog{}, false, identityConverter, stream)
			tableMap := fullTableMap()
			tableMap.Table = []byte(tt.table)
			event := &replication.BinlogEvent{Header: &replication.EventHeader{EventType: tt.eventType}}
			var got []string
			err := filter.FilterRowsEvent(t.Context(), &replication.RowsEvent{Table: tableMap, Rows: tt.rows}, event, mysql.Position{}, func(_ context.Context, change abstract.CDCChange) error {
				got = append(got, change.Kind)
				return nil
			})
			if tt.wantErr != "" {
				require.ErrorIs(t, err, constants.ErrNonRetryable)
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.want, got)
		})
	}
}

// recordedServer is a replication source whose only binlog file is the recorded one.
type recordedServer struct {
	server.EmptyReplicationHandler
	streamer *replication.BinlogStreamer
	raw      []byte
}

func (s recordedServer) HandleQuery(query string) (*mysql.Result, error) {
	names, rows := []string{"name", "value"}, [][]interface{}(nil)
	switch {
	case query == jdbc.MySQLGTIDStateQuery():
		names = []string{"uuid", "mode", "executed", "purged"}
		rows = [][]interface{}{{recordedServerUUID, "ON", recordedServerUUID + ":1-46", ""}}
	case query == jdbc.MySQLServerUUIDQuery():
		names, rows = []string{"uuid"}, [][]interface{}{{recordedServerUUID}}
	case !strings.HasPrefix(query, "SHOW"):
		return nil, nil //nolint:nilnil // the server answers other statements with a plain OK
	}
	resultset, err := mysql.BuildSimpleResultset(names, rows, false)
	return &mysql.Result{Resultset: resultset}, err
}

func (s recordedServer) HandleRegisterSlave([]byte) error { return nil }

func (s recordedServer) HandleBinlogDump(from mysql.Position) (*replication.BinlogStreamer, error) {
	return s.streamer, s.stream(func(start int, _ *mysql.MysqlGTIDSet) bool { return start >= int(from.Pos) })
}

func (s recordedServer) HandleBinlogDumpGTID(executed *mysql.MysqlGTIDSet) (*replication.BinlogStreamer, error) {
	return s.streamer, s.stream(func(_ int, gtid *mysql.MysqlGTIDSet) bool { return gtid == nil || !executed.Contain(gtid) })
}

// stream queues the recorded events that wanted accepts, given their start and transaction. The
// format description always goes first; like a server, it has no position when the dump skips it.
func (s recordedServer) stream(wanted func(start int, gtid *mysql.MysqlGTIDSet) bool) error {
	var gtid *mysql.MysqlGTIDSet
	for start := len(replication.BinLogFileHeader); start < len(s.raw); {
		raw := append([]byte(nil), s.raw[start:]...)
		raw = raw[:binary.LittleEndian.Uint32(raw[9:])]
		eventType := replication.EventType(raw[4])
		if eventType == replication.GTID_EVENT {
			event := &replication.GTIDEvent{}
			if err := event.Decode(raw[replication.EventHeaderSize:]); err != nil {
				return err
			}
			next, err := event.GTIDNext()
			if err != nil {
				return err
			}
			gtid = next.(*mysql.MysqlGTIDSet)
		}
		switch {
		case wanted(start, gtid):
		case eventType == replication.FORMAT_DESCRIPTION_EVENT:
			binary.LittleEndian.PutUint32(raw[13:], 0)
		default:
			start += len(raw)
			continue
		}
		if err := s.streamer.AddEventToStreamer(&replication.BinlogEvent{RawData: raw}); err != nil {
			return err
		}
		start += len(raw)
	}
	return nil
}

// recordedBinlogServer serves the recorded binlog until the test ends and returns its address.
func recordedBinlogServer(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(recordedBinlog)
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	streamer := replication.NewBinlogStreamer()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			peer, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer peer.Close()
				conn, err := server.NewConn(peer, "", "", recordedServer{streamer: streamer, raw: raw})
				for err == nil {
					err = conn.HandleCommand()
				}
			}()
		}
	}()
	t.Cleanup(func() {
		streamer.AddErrorToStreamer(io.EOF)
		_ = listener.Close()
		<-done
	})
	return listener.Addr().String()
}
