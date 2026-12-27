package client

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

func replicaNum(value int32) *rpc.GetReplicaNumResp {
	return &rpc.GetReplicaNumResp{Status: ok(), ReplicaNum: &value}
}

func TestSessionStatus(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)

	server.handle = func(interface{}) (interface{}, error) {
		return &rpc.GetReplicaNumResp{Status: failure(400, "no way")}, nil
	}
	_, err := session.GetReplicaNum()
	var statusErr *StatusError
	if !errors.As(err, &statusErr) || statusErr.Code != 400 || err.Error() != "error occurs: no way" {
		t.Fatalf("unexpected error: %v", err)
	}

	server.handle = func(interface{}) (interface{}, error) {
		num := int32(2)
		return &rpc.GetReplicaNumResp{Status: failure(PartialSuccessCode, "partly"), ReplicaNum: &num}, nil
	}
	if num, err := session.GetReplicaNum(); err != nil || num != 2 {
		t.Fatalf("a partial success should be a success, got %d, %v", num, err)
	}

	// an exception of the server leaves the connection usable
	server.handle = func(interface{}) (interface{}, error) { return nil, errors.New("internal") }
	if _, err = session.GetReplicaNum(); err == nil || !session.isUsable() {
		t.Fatalf("unexpected state after %v", err)
	}
	server.handle = func(interface{}) (interface{}, error) { return replicaNum(3), nil }
	if num, err := session.GetReplicaNum(); err != nil || num != 3 {
		t.Fatalf("got %d, %v", num, err)
	}
}

func TestSessionClosed(t *testing.T) {
	server := startFakeServer(t, 1)
	host, port := server.address()
	session := NewSessionWithDefaultUser(host, port)

	if _, err := session.GetReplicaNum(); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("unexpected error before open: %v", err)
	}
	if err := session.Open(); err != nil {
		t.Fatal(err)
	}
	if session.IsClosed() || session.GetSessionId() != 1 || session.GetHost() != host || session.GetPort() != port {
		t.Fatal("unexpected state of an open session")
	}
	for i := 0; i < 2; i++ {
		if err := session.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := session.GetReplicaNum(); !session.IsClosed() || !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("unexpected error after close: %v", err)
	}
	if _, closed := server.sessions(); !reflect.DeepEqual(closed, []int64{1}) {
		t.Fatalf("closed %v", closed)
	}
}

func TestSessionReopenAfterFailure(t *testing.T) {
	server := startFakeServer(t, 1)
	server.handle = func(interface{}) (interface{}, error) { return replicaNum(1), nil }
	session := openSession(t, server)

	server.dropConnections()
	if _, err := session.GetReplicaNum(); err == nil || session.isUsable() {
		t.Fatalf("unexpected state after %v", err)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := session.Open(); err != nil {
		t.Fatal(err)
	}
	if _, err := session.GetReplicaNum(); err != nil {
		t.Fatal(err)
	}
}

func TestSessionRedirect(t *testing.T) {
	first, second := startFakeServer(t, 1), startFakeServer(t, 100)
	target := net.JoinHostPort(second.address())
	first.handle = func(interface{}) (interface{}, error) {
		return &rpc.GetReplicaNumResp{Status: failure(RedirectCode, target)}, nil
	}
	var usedId int64
	second.handle = func(req interface{}) (interface{}, error) {
		usedId = req.(*rpc.GetReplicaNumReq).SessionId
		return replicaNum(1), nil
	}

	session := openSession(t, first)
	if _, err := session.GetReplicaNum(); err != nil {
		t.Fatal(err)
	}
	if usedId != 100 || net.JoinHostPort(session.GetHost(), session.GetPort()) != target {
		t.Fatalf("not redirected, the request used session %d", usedId)
	}
	if _, closed := first.sessions(); len(closed) != 1 {
		t.Fatal("the session with the first server should be closed")
	}

	// when opening a session
	first.setOpenStatus(failure(RedirectCode, target))
	if session = openSession(t, first); session.GetSessionId() != 101 {
		t.Fatalf("got session %d", session.GetSessionId())
	}

	// in circles
	second.setOpenStatus(failure(RedirectCode, net.JoinHostPort(first.address())))
	host, port := first.address()
	if err := NewSessionWithDefaultUser(host, port).Open(); err == nil || err.Error() != "too many redirects" {
		t.Fatalf("unexpected error: %v", err)
	}

	first.setOpenStatus(failure(RedirectCode, "nowhere"))
	if err := NewSessionWithDefaultUser(host, port).Open(); err == nil || !strings.Contains(err.Error(), "nowhere") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestInsertOrder(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)

	// the same path twice, told apart by its tags
	paths := []string{"b", "a", "a"}
	timestamps := []int64{3, 1}
	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_BINARY, rpc.DataType_BINARY}
	tags := []map[string]string{{"k": "b"}, {"k": "a1"}, {"k": "a2"}}
	rows := [][]interface{}{{int64(30), "x3", nil}, {int64(10), []byte("x1"), "y1"}}
	columns := [][]interface{}{{int64(30), int64(10)}, {"x3", "x1"}, {nil, "y1"}}

	wantPaths := []string{"a", "a", "b"}
	wantTags := []map[string]string{{"k": "a1"}, {"k": "a2"}, {"k": "b"}}
	wantTypes := []rpc.DataType{rpc.DataType_BINARY, rpc.DataType_BINARY, rpc.DataType_LONG}
	wantKeys := []int64{1, 3}

	// inserting again has to give the same result: the parameters must not be reordered
	for i := 0; i < 2; i++ {
		server.handle = func(req interface{}) (interface{}, error) {
			r := req.(*rpc.InsertRowRecordsReq)
			got := NewQueryDataSet(r.Paths, r.DataTypeList, r.Keys, r.ValuesList, r.BitmapList)
			want := [][]interface{}{{"x1", "y1", int64(10)}, {"x3", nil, int64(30)}}
			if !reflect.DeepEqual(got.Values, want) || !reflect.DeepEqual(got.Timestamps, wantKeys) ||
				!reflect.DeepEqual(r.Paths, wantPaths) || !reflect.DeepEqual(r.TagsList, wantTags) ||
				!reflect.DeepEqual(r.DataTypeList, wantTypes) || r.GetTimePrecision() != rpc.TimePrecision_MS {
				t.Errorf("unexpected rows: %v %v", r, got.Values)
			}
			return ok(), nil
		}
		if err := session.InsertRowRecords(paths, timestamps, rows, types, tags, WithTimePrecision(rpc.TimePrecision_MS)); err != nil {
			t.Fatal(err)
		}

		server.handle = func(req interface{}) (interface{}, error) {
			r := req.(*rpc.InsertColumnRecordsReq)
			got := [][]interface{}{
				GetValueByDataTypeList(r.ValuesList[0], []rpc.DataType{rpc.DataType_BINARY, rpc.DataType_BINARY}),
				GetValueByDataTypeList(r.ValuesList[1], []rpc.DataType{rpc.DataType_BINARY}),
				GetValueByDataTypeList(r.ValuesList[2], []rpc.DataType{rpc.DataType_LONG, rpc.DataType_LONG}),
			}
			want := [][]interface{}{{"x1", "x3"}, {"y1"}, {int64(10), int64(30)}}
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(r.BitmapList, [][]byte{{3}, {1}, {3}}) ||
				!reflect.DeepEqual(GetLongArrayFromBytes(r.Keys), wantKeys) || !reflect.DeepEqual(r.TagsList, wantTags) ||
				r.TimePrecision != nil {
				t.Errorf("unexpected columns: %v %v", r, got)
			}
			return ok(), nil
		}
		if err := session.InsertColumnRecords(paths, timestamps, columns, types, tags); err != nil {
			t.Fatal(err)
		}
	}
}

func TestInsertInvalid(t *testing.T) {
	paths, timestamps := []string{"a", "b"}, []int64{1}
	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_LONG}
	tags := []map[string]string{{"k": "v"}}
	row, column := [][]interface{}{{int64(1), int64(2)}}, [][]interface{}{{int64(1)}, {int64(2)}}

	for name, encode := range map[string]func() (*records, error){
		"no paths":  func() (*records, error) { return encodeRows(nil, timestamps, row, types, nil) },
		"no keys":   func() (*records, error) { return encodeColumns(paths, nil, column, types, nil) },
		"types":     func() (*records, error) { return encodeRows(paths, timestamps, row, types[:1], nil) },
		"tags":      func() (*records, error) { return encodeColumns(paths, timestamps, column, types, tags) },
		"rows":      func() (*records, error) { return encodeRows(paths, timestamps, column, types, nil) },
		"columns":   func() (*records, error) { return encodeColumns(paths, timestamps, row, types, nil) },
		"short row": func() (*records, error) { return encodeRows(paths, timestamps, column[:1], types, nil) },
		"long column": func() (*records, error) {
			return encodeColumns(paths, timestamps, [][]interface{}{row[0], row[0]}, types, nil)
		},
		"type of data": func() (*records, error) {
			return encodeRows(paths, timestamps, [][]interface{}{{"a", "b"}}, types, nil)
		},
	} {
		if _, err := encode(); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestTagOptions(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)
	group := map[string][]string{"k": {"v"}}
	groups := []map[string][]string{{"k1": {"v1", "v2"}}, {"k2": {"v3"}}}

	for name, test := range map[string]struct {
		tags       map[string][]string
		options    []QueryOption
		wantTags   []map[string][]string
		wantFilter *rpc.TagFilterType
	}{
		"none":        {nil, nil, nil, nil},
		"empty":       {map[string][]string{}, []QueryOption{WithTagFilterType(rpc.TagFilterType_And)}, nil, nil},
		"group":       {group, nil, []map[string][]string{group}, nil},
		"groups":      {group, []QueryOption{WithTagsList(groups), WithTagFilterType(rpc.TagFilterType_Precise)}, groups, rpc.TagFilterTypePtr(rpc.TagFilterType_Precise)},
		"without tag": {nil, []QueryOption{WithTagFilterType(rpc.TagFilterType_WithoutTag)}, []map[string][]string{}, rpc.TagFilterTypePtr(rpc.TagFilterType_WithoutTag)},
	} {
		server.handle = func(req interface{}) (interface{}, error) {
			r := req.(*rpc.QueryDataReq)
			if !reflect.DeepEqual(r.TagsList, test.wantTags) || !reflect.DeepEqual(r.FilterType, test.wantFilter) {
				t.Errorf("%s: unexpected filter %v %v", name, r.TagsList, r.FilterType)
			}
			return &rpc.QueryDataResp{Status: ok()}, nil
		}
		if dataSet, err := session.Query([]string{"a"}, 0, 1, test.tags, test.options...); err != nil || len(dataSet.Values) != 0 {
			t.Fatalf("%s: got %v, %v", name, dataSet, err)
		}
	}

	server.handle = func(req interface{}) (interface{}, error) {
		r := req.(*rpc.DeleteColumnsReq)
		if !reflect.DeepEqual(r.TagsList, groups) || r.GetFilterType() != rpc.TagFilterType_And {
			t.Errorf("unexpected filter %v %v", r.TagsList, r.FilterType)
		}
		return ok(), nil
	}
	if err := session.DeleteTimeSeries("a", WithTagsList(groups), WithTagFilterType(rpc.TagFilterType_And)); err != nil {
		t.Fatal(err)
	}
}

func TestUpdateUserKeepsWhatIsNotGiven(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)
	server.handle = func(req interface{}) (interface{}, error) {
		if r := req.(*rpc.UpdateUserReq); r.IsSetPassword() || r.IsSetAuths() {
			t.Errorf("unexpected request %v", r)
		}
		return ok(), nil
	}
	if err := session.UpdateUser("user", "", nil); err != nil {
		t.Fatal(err)
	}
}

func encodeRow(t *testing.T, types []rpc.DataType, values ...interface{}) (row, bitmap []byte) {
	t.Helper()
	row, err := RowValuesToBytes(values, types)
	if err != nil {
		t.Fatal(err)
	}
	marks := NewBitmap(len(values))
	for i, value := range values {
		if value != nil {
			_ = marks.Mark(i)
		}
	}
	return row, marks.GetBitmap()
}

func TestStreamDataSet(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)
	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_INTEGER, rpc.DataType_BINARY, rpc.DataType_BOOLEAN}
	batch := func(values ...interface{}) *rpc.QueryDataSetV2 {
		row, bitmap := encodeRow(t, types, values...)
		return &rpc.QueryDataSetV2{ValuesList: [][]byte{row}, BitmapList: [][]byte{bitmap}}
	}
	// an empty batch is not the end as long as there are more results
	batches := []*rpc.FetchResultsResp{
		{Status: ok(), HasMoreResults: true, QueryDataSet: &rpc.QueryDataSetV2{ValuesList: [][]byte{}, BitmapList: [][]byte{}}},
		{Status: ok(), HasMoreResults: true, QueryDataSet: batch(int64(2), nil, nil, false)},
	}
	queryId, warning := int64(7), "careful"
	server.handle = func(req interface{}) (interface{}, error) {
		if _, ok := req.(*rpc.FetchResultsReq); ok {
			if len(batches) == 0 {
				return &rpc.FetchResultsResp{Status: failure(400, "gone")}, nil
			}
			resp := batches[0]
			batches = batches[1:]
			return resp, nil
		}
		return &rpc.ExecuteStatementResp{
			Status: ok(), Type: rpc.SqlType_Query, QueryId: &queryId, Columns: []string{"key", "a", "b", "c"},
			DataTypeList: types, QueryDataSet: batch(int64(1), int32(258), "x", true), WarningMsg: &warning,
		}, nil
	}

	dataSet, err := session.ExecuteQueryWithFetchSize("SELECT ...;", 1)
	if err != nil {
		t.Fatal(err)
	}
	if dataSet.GetWarningMsg() != warning || len(dataSet.GetColumnList()) != 4 || !reflect.DeepEqual(dataSet.GetDataTypeList(), types) || dataSet.GetActualSize() != 1 {
		t.Fatalf("unexpected data set: %v", dataSet)
	}
	want := [][]byte{{1, 0, 0, 0, 0, 0, 0, 0}, {2, 1, 0, 0}, []byte("x"), {1}}
	if row := dataSet.NextRowAsBytes(); !reflect.DeepEqual(row, want) {
		t.Fatalf("got %v", row)
	}
	if row := dataSet.NextRow(); !reflect.DeepEqual(row, []interface{}{int64(2), nil, nil, false}) {
		t.Fatalf("got %v", row)
	}
	// the failure to fetch the rest must not look like the end of the data
	if dataSet.HasMore() || dataSet.NextRow() != nil || dataSet.Err() == nil || !strings.Contains(dataSet.Err().Error(), "gone") {
		t.Fatalf("unexpected error: %v", dataSet.Err())
	}
}

func TestCSVHeader(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)
	columns := []string{"key", "KEY", "a.key", "Key", "a.v"}
	roles := []rpc.ColumnRole{rpc.ColumnRole_ROW_KEY, rpc.ColumnRole_VALUE, rpc.ColumnRole_VALUE, rpc.ColumnRole_ROW_KEY, rpc.ColumnRole_VALUE}
	server.handle = func(interface{}) (interface{}, error) {
		return &rpc.ExecuteStatementResp{Status: ok(), Type: rpc.SqlType_Query, Columns: columns, ColumnRoles: roles}, nil
	}
	dataSet, err := session.ExecuteQuery("SELECT ...;")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dataSet.GetColumnList(), columns) || !reflect.DeepEqual(dataSet.GetColumnRoles(), roles) {
		t.Fatalf("unexpected columns: %v", dataSet)
	}
	want := []string{"key", "`KEY`", "a.key", "Key", "a.v"}
	if header := dataSet.GetCSVHeader(); !reflect.DeepEqual(header, want) {
		t.Fatalf("got %v", header)
	}
}

func TestExecuteQueryWithoutRows(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)
	server.handle = func(req interface{}) (interface{}, error) {
		if _, isFetch := req.(*rpc.FetchResultsReq); isFetch {
			return &rpc.FetchResultsResp{Status: ok()}, nil
		}
		return &rpc.ExecuteStatementResp{Status: ok(), Type: rpc.SqlType_Insert}, nil
	}
	dataSet, err := session.ExecuteQuery("INSERT ...;")
	if err != nil {
		t.Fatal(err)
	}
	if dataSet.HasMore() || dataSet.Err() != nil {
		t.Fatalf("unexpected rows, or %v", dataSet.Err())
	}
}

func TestRegisterTask(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "udf", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"udf/__init__.py": "", "udf/sub/a.py": "class A: pass"} {
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	defer os.Chdir(cwd)
	dir, _ = os.Getwd()

	server := startFakeServer(t, 1)
	session := openSession(t, server)
	path := "udf"
	var load *rpc.LoadUDFReq
	server.handle = func(req interface{}) (interface{}, error) {
		if r, isLoad := req.(*rpc.LoadUDFReq); isLoad {
			load = r
			return &rpc.LoadUDFResp{Status: ok()}, nil
		}
		return &rpc.ExecuteSqlResp{Status: ok(), Type: rpc.SqlType_RegisterTask, UDFModulePath: &path}, nil
	}

	// "udf" is a part of the names as well, which have to stay as they are
	statement := `CREATE FUNCTION UDAF "udf_a" FROM "udf.sub.A" IN "udf";`
	want := `CREATE FUNCTION UDAF "udf_a" FROM "udf.sub.A" IN "` + filepath.ToSlash(filepath.Join(dir, "udf")) + `";`
	if err = session.ExecuteRegisterTask(statement); err != nil {
		t.Fatal(err)
	}
	if load == nil || load.IsRemote || load.UdfFile == nil || len(load.UdfFile) != 0 || load.Statement != want {
		t.Fatalf("unexpected request %v", load)
	}

	if err = session.ExecuteRegisterTaskWithRemote(statement, true); err != nil {
		t.Fatal(err)
	}
	if !load.IsRemote || load.Statement != want {
		t.Fatalf("unexpected request %v", load)
	}
	reader, err := zip.NewReader(bytes.NewReader(load.UdfFile), int64(len(load.UdfFile)))
	if err != nil {
		t.Fatal(err)
	}
	entries := map[string]string{}
	for _, file := range reader.File {
		content, err := file.Open()
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(content)
		entries[file.Name] = string(data)
	}
	if !reflect.DeepEqual(entries, map[string]string{"udf/": "", "udf/__init__.py": "", "udf/sub/": "", "udf/sub/a.py": "class A: pass"}) {
		t.Fatalf("unexpected zip: %v", entries)
	}

	// IGinX has already read an absolute path on its own host
	load, path = nil, filepath.Join(dir, "udf")
	if err = session.ExecuteRegisterTask(statement); err != nil || load != nil {
		t.Fatalf("unexpected request %v, or %v", load, err)
	}
	path = "missing"
	if err = session.ExecuteRegisterTask(`CREATE FUNCTION UDAF "a" FROM "b" IN "missing";`); !os.IsNotExist(err) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestIsLocalHost(t *testing.T) {
	for host, want := range map[string]bool{"127.0.0.1": true, "localhost": true, "::1": true, "192.0.2.1": false, "example.com": false} {
		if got := isLocalHost(host); got != want {
			t.Errorf("%s: got %v", host, got)
		}
	}
}

func TestTransformJobByYaml(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job.yaml")
	content := `
tasklist:
  - taskType: "sql"
    timeout: 100
    sqlList: ["SELECT a FROM b;"]
  - TaskType: python
    dataFlowType: "Batch"
    pyTaskName: "T"
    outputPrefix: "p"
exportType: "none"
schedule: "every 10 second"
stopOnFailure: false
notification:
  email: {hostName: "smtp", userName: "u", password: "p", from: "f", to: ["t1", "t2"]}
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	server := startFakeServer(t, 5)
	session := openSession(t, server)
	server.handle = func(req interface{}) (interface{}, error) {
		if _, isSql := req.(*rpc.ExecuteSqlReq); isSql {
			return &rpc.ExecuteSqlResp{Status: ok(), Type: rpc.SqlType_CommitTransformJob, JobYamlPath: &path}, nil
		}
		timeout, noTimeout, name, prefix, schedule, stop := int64(100), int64(0), "T", "p", "every 10 second", false
		want := &rpc.CommitTransformJobReq{
			SessionId: 5,
			TaskList: []*rpc.TaskInfo{
				{TaskType: rpc.TaskType_SQL, DataFlowType: rpc.DataFlowType_STREAM, Timeout: &timeout, SqlList: []string{"SELECT a FROM b;"}},
				{TaskType: rpc.TaskType_PYTHON, DataFlowType: rpc.DataFlowType_BATCH, Timeout: &noTimeout, PyTaskName: &name, OutputPrefix: &prefix},
			},
			ExportType: rpc.ExportType_LOG, Schedule: &schedule, StopOnFailure: &stop,
			Notification: &rpc.Notification{Email: &rpc.Email{HostName: "smtp", SmtpPort: "465", Username: "u", Password: "p", FromAddr: "f", ToAddrs: []string{"t1", "t2"}}},
		}
		if !reflect.DeepEqual(req, want) {
			got, _ := json.Marshal(req)
			t.Errorf("unexpected request %s", got)
		}
		return &rpc.CommitTransformJobResp{Status: ok(), JobId: 9}, nil
	}
	if id, err := session.CommitTransformJob(`COMMIT TRANSFORM JOB "...";`); err != nil || id != 9 {
		t.Fatalf("got %d, %v", id, err)
	}

	for name, content := range map[string]string{
		"no tasks":    `exportType: none`,
		"export type": "taskList: [{taskType: sql}]\nexportType: paper",
		"task type":   "taskList: [{taskType: cobol}]\nexportType: none",
		"data flow":   "taskList: [{taskType: python}]\nexportType: none",
		"syntax":      "taskList: [",
	} {
		if _, err := parseTransformJob([]byte(content)); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	if _, err := session.CommitTransformJobByYaml(path + ".missing"); !os.IsNotExist(err) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestMergeAndSortPaths(t *testing.T) {
	paths := []string{"c", "a.b", "a.*", "b"}
	if got := mergeAndSortPaths(paths); !reflect.DeepEqual(got, []string{"a.*", "b", "c"}) {
		t.Fatalf("got %v", got)
	}
	if !reflect.DeepEqual(paths, []string{"c", "a.b", "a.*", "b"}) {
		t.Fatalf("the parameter was changed to %v", paths)
	}
	if got := mergeAndSortPaths([]string{"a", "*"}); !reflect.DeepEqual(got, []string{"*"}) {
		t.Fatalf("got %v", got)
	}
}
