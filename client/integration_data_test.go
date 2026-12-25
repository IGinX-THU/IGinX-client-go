package client

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

// See integration_test.go for how to run the tests in this file.

func TestIntegrationSampleValues(t *testing.T) {
	session, prefix := integrationSession(t)
	var names []string
	var types []rpc.DataType
	var columns [][]interface{}
	keys := []int64{0, 1, 2, 3, math.MaxInt64 - 1}
	for dataType, values := range sampleValues {
		names = append(names, strings.ToLower(dataType.String()))
		types = append(types, dataType)
		column := make([]interface{}, len(keys)) // the last value is null
		copy(column, values)
		columns = append(columns, column)
	}
	rows := make([][]interface{}, len(keys))
	for i := range rows {
		for _, column := range columns {
			rows[i] = append(rows[i], column[i])
		}
	}

	for api, insert := range map[string]func(paths []string) error{
		"row":             func(paths []string) error { return session.InsertRowRecords(paths, keys, rows, types, nil) },
		"non_aligned_row": func(paths []string) error { return session.InsertNonAlignedRowRecords(paths, keys, rows, types, nil) },
		"column":          func(paths []string) error { return session.InsertColumnRecords(paths, keys, columns, types, nil) },
		"non_aligned_column": func(paths []string) error {
			return session.InsertNonAlignedColumnRecords(paths, keys, columns, types, nil)
		},
	} {
		t.Run(api, func(t *testing.T) {
			var paths []string
			for _, name := range names {
				paths = append(paths, prefix+"."+api+"."+name)
			}
			must(t, insert(paths))
			for i, path := range paths {
				dataSet, err := session.Query([]string{path}, 0, math.MaxInt64, nil)
				must(t, err)
				equal(t, dataSet.Types, types[i:i+1])
				var got []interface{}
				for _, row := range dataSet.Values {
					got = append(got, row...)
				}
				equal(t, got, sampleValues[types[i]])
				equal(t, dataSet.Timestamps, keys[:len(got)])
			}
		})
	}
	// IGinX has to understand the values as well, not only to give them back
	table := prefix + ".row"
	for condition, want := range map[string][]int64{
		"boolean = true": {0}, "integer = -2147483648": {2}, "long = 9223372036854775807": {3},
		"float < -1": {1}, "double < -1": {1}, "binary = '中文 🙂'": {2},
	} {
		dataSet := execute(t, session, "SELECT * FROM "+table+" WHERE "+condition+";").GetQueryDataSet()
		if fmt.Sprint(dataSet.Timestamps) != fmt.Sprint(want) {
			t.Errorf("%s: got %v", condition, dataSet.Timestamps)
		}
	}
}

func TestIntegrationManyRows(t *testing.T) {
	session, prefix := integrationSession(t)
	const rowsNum, columnsNum, batch = 5000, 9, 1000 // the bitmap of a row takes more than a byte
	var paths []string
	var types []rpc.DataType
	for i := 0; i < columnsNum; i++ {
		paths = append(paths, fmt.Sprintf("%s.c%d", prefix, i))
		types = append(types, []rpc.DataType{rpc.DataType_LONG, rpc.DataType_BINARY, rpc.DataType_DOUBLE}[i%3])
	}
	value := func(row, column int) interface{} {
		if (row+column)%5 == 0 {
			return nil
		}
		return []interface{}{int64(row * column), fmt.Sprintf("%d-%d", row, column), float64(row) / 4}[column%3]
	}
	sum := int64(0)
	for start := 0; start < rowsNum; start += batch {
		var keys []int64
		var rows [][]interface{}
		for i := start + batch - 1; i >= start; i-- { // the client sorts them
			row := make([]interface{}, columnsNum)
			for j := range row {
				row[j] = value(i, j)
			}
			if row[3] != nil {
				sum += row[3].(int64)
			}
			keys = append(keys, int64(i))
			rows = append(rows, row)
		}
		must(t, session.InsertNonAlignedRowRecords(paths, keys, rows, types, nil))
	}
	check := func(row int, values []interface{}) {
		for j, got := range values {
			if want := value(row, j); got != want {
				t.Fatalf("row %d, column %d: got %v, want %v", row, j, got, want)
			}
		}
	}

	dataSet, err := session.Query(paths, 0, rowsNum, nil)
	must(t, err)
	equal(t, dataSet.Paths, paths)
	equal(t, len(dataSet.Values), rowsNum)
	for i, values := range dataSet.Values {
		equal(t, dataSet.Timestamps[i], int64(i))
		check(i, values)
	}

	// two queries at a time, in batches that do not divide the number of rows
	first, err := session.ExecuteQueryWithFetchSize("SELECT * FROM "+prefix+";", 333)
	must(t, err)
	second, err := session.ExecuteQueryWithFetchSize("SELECT * FROM "+prefix+";", 512)
	must(t, err)
	equal(t, first.GetColumnList(), append([]string{"key"}, paths...))
	for i := 0; i < rowsNum; i++ {
		for _, stream := range []*StreamDataSet{first, second} {
			values := stream.NextRow()
			if len(values) != columnsNum+1 || values[0] != int64(i) {
				t.Fatalf("row %d: got %v, %v", i, values, stream.Err())
			}
			check(i, values[1:])
		}
	}
	for _, stream := range []*StreamDataSet{first, second} {
		equal(t, stream.HasMore(), false)
		must(t, stream.Err())
		must(t, stream.Close())
	}

	aggregate, err := session.AggregateQuery([]string{paths[3]}, 0, rowsNum, rpc.AggregateType_SUM, nil)
	must(t, err)
	equal(t, aggregate.Values, []interface{}{sum})
}

func TestIntegrationAggregates(t *testing.T) {
	session, prefix := integrationSession(t)
	paths := []string{prefix + ".a", prefix + ".b"}
	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_DOUBLE}
	must(t, session.InsertNonAlignedRowRecords(paths, []int64{1, 2, 3, 4, 9}, [][]interface{}{
		{int64(3), 1.5}, {int64(1), nil}, {int64(4), 0.5}, {int64(8), 4.0}, {int64(100), nil},
	}, types, nil))

	for aggregateType, want := range map[rpc.AggregateType][]interface{}{
		rpc.AggregateType_MAX:         {int64(8), 4.0},
		rpc.AggregateType_MIN:         {int64(1), 0.5},
		rpc.AggregateType_SUM:         {int64(16), 6.0},
		rpc.AggregateType_COUNT:       {int64(4), int64(3)},
		rpc.AggregateType_AVG:         {4.0, 2.0},
		rpc.AggregateType_FIRST_VALUE: {int64(3), 1.5},
		rpc.AggregateType_LAST_VALUE:  {int64(8), 4.0},
	} {
		dataSet, err := session.AggregateQuery(paths, 1, 5, aggregateType, nil)
		must(t, err)
		equal(t, len(dataSet.Paths), len(paths))
		if fmt.Sprint(dataSet.Values) != fmt.Sprint(want) {
			t.Errorf("%s: got %v, want %v", aggregateType, dataSet.Values, want)
		}
	}

	dataSet, err := session.DownSampleQuery(paths[:1], 1, 7, rpc.AggregateType_SUM, 3, nil)
	must(t, err)
	var sums []interface{}
	for _, row := range dataSet.Values {
		sums = append(sums, row[len(row)-1])
	}
	equal(t, sums, []interface{}{int64(8), int64(8)}) // [1, 4) and [4, 7)

	last, err := session.LastQuery(paths, 0, nil)
	must(t, err)
	got := map[string]interface{}{}
	for i, row := range last.Values {
		got[fmt.Sprint(row[0])] = fmt.Sprintf("%d: %v", last.Timestamps[i], row[1])
	}
	equal(t, got, map[string]interface{}{paths[0]: "9: 100", paths[1]: "4: 4.0"})
}

func TestIntegrationDelete(t *testing.T) {
	session, prefix := integrationSession(t)
	paths := []string{prefix + ".x.a", prefix + ".x.b", prefix + ".y.a"}
	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_LONG, rpc.DataType_LONG}
	must(t, session.InsertColumnRecords(paths, []int64{1, 2, 3}, [][]interface{}{
		{int64(1), int64(2), int64(3)}, {int64(1), int64(2), int64(3)}, {int64(1), int64(2), int64(3)},
	}, types, nil))
	remaining := func() map[string][]int64 {
		t.Helper()
		ret := map[string][]int64{}
		for _, path := range paths {
			dataSet, err := session.Query([]string{path}, 0, 10, nil)
			must(t, err)
			if len(dataSet.Timestamps) > 0 {
				ret[path] = dataSet.Timestamps
			}
		}
		return ret
	}
	columns := func() (ret []string) {
		t.Helper()
		all, err := session.ListTimeSeries()
		must(t, err)
		for _, column := range all {
			if strings.HasPrefix(column.GetPath(), prefix+".") {
				ret = append(ret, column.GetPath())
			}
		}
		sort.Strings(ret)
		return ret
	}
	equal(t, columns(), paths)

	must(t, session.BatchDeleteData([]string{paths[0], paths[2]}, 1, 3, nil)) // the end is not included
	equal(t, remaining(), map[string][]int64{paths[0]: {3}, paths[1]: {1, 2, 3}, paths[2]: {3}})
	must(t, session.DeleteData(prefix+".x.*", 3, 4, nil))
	equal(t, remaining(), map[string][]int64{paths[1]: {1, 2}, paths[2]: {3}})
	must(t, session.BatchDeleteTimeSeries([]string{paths[1], paths[2]}))
	equal(t, remaining(), map[string][]int64{})
	must(t, session.DeleteTimeSeries(prefix+".*"))
	equal(t, len(columns()), 0)
	must(t, session.DeleteTimeSeries(prefix+".missing"))
}

// A refused request has to return the reason, and leave the session usable.
func TestIntegrationErrors(t *testing.T) {
	session, prefix := integrationSession(t)
	host, port := integrationAddress(t)
	refused := func(name string, err error) {
		t.Helper()
		var statusErr *StatusError
		if !errors.As(err, &statusErr) || statusErr.Message == "" {
			t.Errorf("%s: unexpected error: %v", name, err)
		}
	}
	refused("wrong password", NewSession(host, port, DefaultUsername, "wrong").Open())
	refused("unknown user", NewSession(host, port, "gotest_nobody", "x").Open())
	_, err := session.ExecuteQuery("SELECT FROM;")
	refused("syntax", err)

	name := "gotest_reader"
	_ = session.DeleteUser(name)
	must(t, session.AddUser(name, "pw", []rpc.AuthType{rpc.AuthType_Read}))
	defer session.DeleteUser(name)
	refused("user that exists", session.AddUser(name, "pw", nil))
	reader := NewSession(host, port, name, "pw")
	must(t, reader.Open())
	defer reader.Close()
	paths, types, values := []string{prefix + ".a"}, []rpc.DataType{rpc.DataType_LONG}, [][]interface{}{{int64(1)}}
	refused("insert without permission", reader.InsertRowRecords(paths, []int64{1}, values, types, nil))
	refused("delete without permission", reader.DeleteTimeSeries(paths[0]))
	_, err = reader.GetClusterInfo()
	refused("cluster info without permission", err)
	must(t, session.InsertRowRecords(paths, []int64{1}, values, types, nil))
	dataSet, err := reader.Query(paths, 0, 10, nil)
	must(t, err)
	equal(t, dataSet.Values, values)
}

func TestIntegrationSharedSession(t *testing.T) {
	session, prefix := integrationSession(t)
	var group sync.WaitGroup
	for i := 0; i < 8; i++ {
		group.Add(1)
		go func(id int64) {
			defer group.Done()
			paths := []string{fmt.Sprintf("%s.c%d", prefix, id)}
			types := []rpc.DataType{rpc.DataType_LONG}
			for key := int64(0); key < 5; key++ {
				if err := session.InsertRowRecords(paths, []int64{key}, [][]interface{}{{id*100 + key}}, types, nil); err != nil {
					t.Error(err)
					return
				}
				dataSet, err := session.Query(paths, key, key+1, nil)
				if err != nil || len(dataSet.Values) != 1 || dataSet.Values[0][0] != id*100+key {
					t.Errorf("column %d, key %d: got %v, %v", id, key, dataSet, err)
					return
				}
			}
		}(int64(i))
	}
	group.Wait()
}

// proxy passes connections on to IGinX, and can break them.
type proxy struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func startProxy(t *testing.T, target string) *proxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	p := &proxy{Listener: listener}
	t.Cleanup(func() {
		_ = listener.Close()
		p.breakConnections()
	})
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, server)
			p.mu.Unlock()
			pass := func(to, from net.Conn) {
				_, _ = io.Copy(to, from)
				_ = to.Close()
			}
			go pass(client, server)
			go pass(server, client)
		}
	}()
	return p
}

func (p *proxy) breakConnections() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
}

func TestIntegrationLostConnections(t *testing.T) {
	direct, prefix := integrationSession(t)
	execute(t, direct, "INSERT INTO "+prefix+" (key, a) VALUES (1, 1);")
	proxy := startProxy(t, net.JoinHostPort(integrationAddress(t)))
	host, port, _ := net.SplitHostPort(proxy.Addr().String())
	query := func(session *Session) error {
		dataSet, err := session.Query([]string{prefix + ".a"}, 0, 10, nil)
		if err == nil && len(dataSet.Values) != 1 {
			err = fmt.Errorf("%d rows", len(dataSet.Values))
		}
		return err
	}

	session := NewSessionWithDefaultUser(host, port)
	must(t, session.Open())
	must(t, query(session))
	proxy.breakConnections()
	var statusErr *StatusError
	if err := query(session); err == nil || errors.As(err, &statusErr) {
		t.Fatalf("unexpected error: %v", err)
	}
	must(t, session.Close())
	must(t, session.Open())
	must(t, query(session))
	must(t, session.Close())

	pool, err := NewSessionPool(host, port, DefaultUsername, DefaultPassword)
	must(t, err)
	defer pool.Close()
	for i := 0; i < 3; i++ {
		var group sync.WaitGroup
		for j := 0; j < 2*DefaultPoolSize; j++ {
			group.Add(1)
			go func() {
				defer group.Done()
				if err := pool.Do(query); err != nil {
					t.Error(err)
				}
			}()
		}
		group.Wait()
		proxy.breakConnections()
	}
}
