package client

import (
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

// requestTest is a method of Session that sends one request.
type requestTest struct {
	call   func(s *Session) (interface{}, error)
	req    interface{} // the request IGinX has to get
	resp   interface{} // what it answers
	result interface{} // what the method has to return then
}

func noResult(err error) (interface{}, error) { return nil, err }

func requestTests(t *testing.T) map[string]requestTest {
	var (
		paths    = []string{"a", "b"}
		types    = []rpc.DataType{rpc.DataType_LONG, rpc.DataType_BINARY}
		groups   = []map[string][]string{{"k": {"v"}}}
		tags     = []map[string]string{{"k": "v"}, {}}
		keys, _  = TimestampsToBytes([]int64{1, 2})
		ms       = WithTimePrecision(rpc.TimePrecision_MS)
		msPtr    = rpc.TimePrecisionPtr(rpc.TimePrecision_MS)
		precise  = WithTagFilterType(rpc.TagFilterType_Precise)
		filter   = rpc.TagFilterTypePtr(rpc.TagFilterType_Precise)
		row1, b1 = encodeRow(t, types, int64(10), "x")
		row2, b2 = encodeRow(t, types, nil, "y")
		a, bA    = encodeRow(t, []rpc.DataType{rpc.DataType_LONG, rpc.DataType_LONG}, int64(10), nil)
		b, bB    = encodeRow(t, []rpc.DataType{rpc.DataType_BINARY, rpc.DataType_BINARY}, "x", "y")
		rows     = [][]interface{}{{int64(10), "x"}, {nil, "y"}}
		columns  = [][]interface{}{{int64(10), nil}, {"x", "y"}}
		data     = &rpc.QueryDataSet{Keys: keys, ValuesList: [][]byte{row1, row2}, BitmapList: [][]byte{b1, b2}}
		dataSet  = &QueryDataSet{Paths: paths, TagsList: tags, Types: types, Timestamps: []int64{1, 2}, Values: rows}

		id, num, replicas = int64(7), int64(8), int32(3)
		fetchSize         = int32(5)
		text, password    = "text", "pw"
		read              = []rpc.AuthType{rpc.AuthType_Read}
		stop              = true
		finished          = rpc.JobState_JOB_FINISHED
		jobs              = map[rpc.JobState][]int64{finished: {7, 8}}
		tasks             = []*rpc.TaskInfo{{TaskType: rpc.TaskType_SQL, DataFlowType: rpc.DataFlowType_STREAM, SqlList: []string{"q"}}}
		chunk             = &rpc.FileChunk{FileName: "f", Offset: 3, Data: []byte{0, 255}, ChunkSize: 2}
		removed           = []*rpc.RemovedStorageEngineInfo{{IP: "h", Port: 1, SchemaPrefix: "s", DataPrefix: "d"}}
	)
	return map[string]requestTest{
		"AddStorageEngine": {
			func(s *Session) (interface{}, error) {
				return noResult(s.AddStorageEngine("h", "1", "iotdb12", map[string]string{"k": "v"}))
			},
			&rpc.AddStorageEnginesReq{SessionId: 1, StorageEngines: []*rpc.StorageEngine{{IP: "h", Port: 1, Type: rpc.StorageEngineType_iotdb12, ExtraParams: map[string]string{"k": "v"}}}},
			ok(), nil,
		},
		"RemoveStorageEngine": {
			func(s *Session) (interface{}, error) { return noResult(s.RemoveStorageEngine(removed, true)) },
			&rpc.RemoveStorageEngineReq{SessionId: 1, RemovedStorageEngineInfoList: removed, ForAllIginx: true},
			ok(), nil,
		},
		"GetReplicaNum": {
			func(s *Session) (interface{}, error) { return s.GetReplicaNum() },
			&rpc.GetReplicaNumReq{SessionId: 1},
			&rpc.GetReplicaNumResp{Status: ok(), ReplicaNum: &replicas}, replicas,
		},
		"GetClusterInfo": {
			func(s *Session) (interface{}, error) { return s.GetClusterInfo() },
			&rpc.GetClusterInfoReq{SessionId: 1},
			clusterInfoResp(), clusterInfo(),
		},
		"AddUser": {
			func(s *Session) (interface{}, error) { return noResult(s.AddUser("u", "pw", read)) },
			&rpc.AddUserReq{SessionId: 1, Username: "u", Password: "pw", Auths: read},
			ok(), nil,
		},
		"UpdateUser": {
			func(s *Session) (interface{}, error) { return noResult(s.UpdateUser("u", "pw", read)) },
			&rpc.UpdateUserReq{SessionId: 1, Username: "u", Password: &password, Auths: read},
			ok(), nil,
		},
		"DeleteUser": {
			func(s *Session) (interface{}, error) { return noResult(s.DeleteUser("u")) },
			&rpc.DeleteUserReq{SessionId: 1, Username: "u"},
			ok(), nil,
		},
		"GetUsers": {
			func(s *Session) (interface{}, error) { return s.GetUsers("u", "v") },
			&rpc.GetUserReq{SessionId: 1, Usernames: []string{"u", "v"}},
			&rpc.GetUserResp{Status: ok(), Usernames: []string{"u"}, UserTypes: []rpc.UserType{rpc.UserType_OrdinaryUser}, Auths: [][]rpc.AuthType{read}},
			[]User{{Username: "u", Type: rpc.UserType_OrdinaryUser, Auths: read}},
		},
		"GetUsers/all": {
			func(s *Session) (interface{}, error) { return s.GetUsers() },
			&rpc.GetUserReq{SessionId: 1},
			&rpc.GetUserResp{Status: ok()}, []User(nil),
		},
		"ListTimeSeries": {
			func(s *Session) (interface{}, error) { return s.ListTimeSeries() },
			&rpc.ShowColumnsReq{SessionId: 1},
			&rpc.ShowColumnsResp{Status: ok(), Paths: paths, DataTypeList: types},
			[]TimeSeries{{"a", rpc.DataType_LONG}, {"b", rpc.DataType_BINARY}},
		},
		"DeleteTimeSeries": {
			func(s *Session) (interface{}, error) { return noResult(s.DeleteTimeSeries("a")) },
			&rpc.DeleteColumnsReq{SessionId: 1, Paths: []string{"a"}},
			ok(), nil,
		},
		"BatchDeleteTimeSeries": {
			func(s *Session) (interface{}, error) {
				return noResult(s.BatchDeleteTimeSeries(paths, WithTagsList(groups), precise))
			},
			&rpc.DeleteColumnsReq{SessionId: 1, Paths: paths, TagsList: groups, FilterType: filter},
			ok(), nil,
		},
		"DeleteData": {
			func(s *Session) (interface{}, error) { return noResult(s.DeleteData("a", 1, 2, groups[0])) },
			&rpc.DeleteDataInColumnsReq{SessionId: 1, Paths: []string{"a"}, StartKey: 1, EndKey: 2, TagsList: groups},
			ok(), nil,
		},
		"BatchDeleteData": {
			func(s *Session) (interface{}, error) {
				return noResult(s.BatchDeleteData(paths, 1, 2, groups[0], precise))
			},
			&rpc.DeleteDataInColumnsReq{SessionId: 1, Paths: paths, StartKey: 1, EndKey: 2, TagsList: groups, FilterType: filter},
			ok(), nil,
		},
		"InsertRowRecords": {
			func(s *Session) (interface{}, error) {
				return noResult(s.InsertRowRecords(paths, []int64{1, 2}, rows, types, tags, ms))
			},
			&rpc.InsertRowRecordsReq{SessionId: 1, Paths: paths, Keys: keys, ValuesList: [][]byte{row1, row2}, BitmapList: [][]byte{b1, b2}, DataTypeList: types, TagsList: tags, TimePrecision: msPtr},
			ok(), nil,
		},
		"InsertNonAlignedRowRecords": {
			func(s *Session) (interface{}, error) {
				return noResult(s.InsertNonAlignedRowRecords(paths, []int64{1, 2}, rows, types, tags, ms))
			},
			&rpc.InsertNonAlignedRowRecordsReq{SessionId: 1, Paths: paths, Keys: keys, ValuesList: [][]byte{row1, row2}, BitmapList: [][]byte{b1, b2}, DataTypeList: types, TagsList: tags, TimePrecision: msPtr},
			ok(), nil,
		},
		"InsertColumnRecords": {
			func(s *Session) (interface{}, error) {
				return noResult(s.InsertColumnRecords(paths, []int64{1, 2}, columns, types, tags, ms))
			},
			&rpc.InsertColumnRecordsReq{SessionId: 1, Paths: paths, Keys: keys, ValuesList: [][]byte{a, b}, BitmapList: [][]byte{bA, bB}, DataTypeList: types, TagsList: tags, TimePrecision: msPtr},
			ok(), nil,
		},
		"InsertNonAlignedColumnRecords": {
			func(s *Session) (interface{}, error) {
				return noResult(s.InsertNonAlignedColumnRecords(paths, []int64{1, 2}, columns, types, tags, ms))
			},
			&rpc.InsertNonAlignedColumnRecordsReq{SessionId: 1, Paths: paths, Keys: keys, ValuesList: [][]byte{a, b}, BitmapList: [][]byte{bA, bB}, DataTypeList: types, TagsList: tags, TimePrecision: msPtr},
			ok(), nil,
		},
		"Query": {
			func(s *Session) (interface{}, error) { return s.Query(paths, 1, 3, groups[0], ms, precise) },
			&rpc.QueryDataReq{SessionId: 1, Paths: paths, StartKey: 1, EndKey: 3, TagsList: groups, TimePrecision: msPtr, FilterType: filter},
			&rpc.QueryDataResp{Status: ok(), Paths: paths, TagsList: tags, DataTypeList: types, QueryDataSet: data}, dataSet,
		},
		"DownSampleQuery": {
			func(s *Session) (interface{}, error) {
				return s.DownSampleQuery(paths, 1, 3, rpc.AggregateType_AVG, 2, groups[0], ms, precise)
			},
			&rpc.DownsampleQueryReq{SessionId: 1, Paths: paths, StartKey: 1, EndKey: 3, AggregateType: rpc.AggregateType_AVG, Precision: 2, TagsList: groups, TimePrecision: msPtr, FilterType: filter},
			&rpc.DownsampleQueryResp{Status: ok(), Paths: paths, TagsList: tags, DataTypeList: types, QueryDataSet: data}, dataSet,
		},
		"LastQuery": {
			func(s *Session) (interface{}, error) { return s.LastQuery(paths, 1, groups[0], ms, precise) },
			&rpc.LastQueryReq{SessionId: 1, Paths: paths, StartKey: 1, TagsList: groups, TimePrecision: msPtr, FilterType: filter},
			&rpc.LastQueryResp{Status: ok(), Paths: paths, TagsList: tags, DataTypeList: types, QueryDataSet: data}, dataSet,
		},
		"AggregateQuery": {
			func(s *Session) (interface{}, error) {
				return s.AggregateQuery(paths, 1, 3, rpc.AggregateType_MAX, groups[0], ms, precise)
			},
			&rpc.AggregateQueryReq{SessionId: 1, Paths: paths, StartKey: 1, EndKey: 3, AggregateType: rpc.AggregateType_MAX, TagsList: groups, TimePrecision: msPtr, FilterType: filter},
			&rpc.AggregateQueryResp{Status: ok(), Paths: paths, DataTypeList: types, Keys: keys, ValuesList: row1},
			&AggregateQueryDataSet{Paths: paths, AggregateType: rpc.AggregateType_MAX, Timestamps: []int64{1, 2}, Values: rows[0]},
		},
		"AggregateQuery/no match": {
			func(s *Session) (interface{}, error) {
				return s.AggregateQuery(paths, 1, 3, rpc.AggregateType_MAX, nil)
			},
			&rpc.AggregateQueryReq{SessionId: 1, Paths: paths, StartKey: 1, EndKey: 3, AggregateType: rpc.AggregateType_MAX},
			&rpc.AggregateQueryResp{Status: ok(), Paths: paths, DataTypeList: types},
			&AggregateQueryDataSet{Paths: paths, AggregateType: rpc.AggregateType_MAX},
		},
		"CurveMatch": {
			func(s *Session) (interface{}, error) { return s.CurveMatch(paths, 1, 3, []float64{0.5, 1}, 2) },
			&rpc.CurveMatchReq{SessionId: 1, Paths: paths, StartKey: 1, EndKey: 3, CurveQuery: []float64{0.5, 1}, CurveUnit: 2},
			&rpc.CurveMatchResp{Status: ok(), MatchedPath: &paths[1], MatchedKey: &id},
			&CurveMatchResult{MatchedPath: "b", MatchedTimestamp: 7},
		},
		"ExecuteSQL": {
			func(s *Session) (interface{}, error) { return s.ExecuteSQL("COUNT POINTS;") },
			&rpc.ExecuteSqlReq{SessionId: 1, Statement: "COUNT POINTS;"},
			&rpc.ExecuteSqlResp{Status: ok(), Type: rpc.SqlType_CountPoints, PointsNum: &num},
			&SQLDataSet{Type: rpc.SqlType_CountPoints, PointsNum: num},
		},
		"ExecuteQueryWithFetchSize": {
			func(s *Session) (interface{}, error) {
				dataSet, err := s.ExecuteQueryWithFetchSize("q", fetchSize)
				if err != nil {
					return nil, err
				}
				return []interface{}{dataSet.GetColumnList(), dataSet.NextRow(), dataSet.NextRow()}, nil
			},
			&rpc.ExecuteStatementReq{SessionId: 1, Statement: "q", FetchSize: &fetchSize},
			&rpc.ExecuteStatementResp{Status: ok(), Type: rpc.SqlType_Query, QueryId: &id, Columns: paths, DataTypeList: types,
				QueryDataSet: &rpc.QueryDataSetV2{ValuesList: data.ValuesList, BitmapList: data.BitmapList}},
			[]interface{}{paths, rows[0], rows[1]},
		},
		"fetchResult": {
			func(s *Session) (interface{}, error) {
				rows, hasMore, err := s.fetchResult(id, fetchSize)
				return []interface{}{rows, hasMore}, err
			},
			&rpc.FetchResultsReq{SessionId: 1, QueryId: id, FetchSize: &fetchSize},
			&rpc.FetchResultsResp{Status: ok(), HasMoreResults: true}, []interface{}{(*rpc.QueryDataSetV2)(nil), true},
		},
		"StreamDataSet.Close": {
			func(s *Session) (interface{}, error) {
				return noResult(NewStreamDataSet(s, 1, id, nil, nil, nil, nil).Close())
			},
			&rpc.CloseStatementReq{SessionId: 1, QueryId: id},
			ok(), nil,
		},
		"UploadFileChunk": {
			func(s *Session) (interface{}, error) { return noResult(s.UploadFileChunk(chunk)) },
			&rpc.UploadFileReq{SessionId: 1, FileChunk: chunk},
			ok(), nil,
		},
		"ExecuteLoadCSV": {
			func(s *Session) (interface{}, error) {
				columns, num, err := s.ExecuteLoadCSV("LOAD", "f")
				return []interface{}{columns, num}, err
			},
			&rpc.LoadCSVReq{SessionId: 1, Statement: "LOAD", CsvFileName: "f"},
			&rpc.LoadCSVResp{Status: ok(), Columns: paths, RecordsNum: &num}, []interface{}{paths, num},
		},
		"CommitTransformTasks": {
			func(s *Session) (interface{}, error) {
				return s.CommitTransformTasks(tasks, rpc.ExportType_FILE, "text", "", stop)
			},
			&rpc.CommitTransformJobReq{SessionId: 1, TaskList: tasks, ExportType: rpc.ExportType_FILE, FileName: &text, StopOnFailure: &stop},
			&rpc.CommitTransformJobResp{Status: ok(), JobId: id}, id,
		},
		"QueryTransformJobStatus": {
			func(s *Session) (interface{}, error) { return s.QueryTransformJobStatus(id) },
			&rpc.QueryTransformJobStatusReq{SessionId: 1, JobId: id},
			&rpc.QueryTransformJobStatusResp{Status: ok(), JobState: finished}, finished,
		},
		"ShowEligibleJob": {
			func(s *Session) (interface{}, error) { return s.ShowEligibleJob(&finished) },
			&rpc.ShowEligibleJobReq{SessionId: 1, JobState: &finished},
			&rpc.ShowEligibleJobResp{Status: ok(), JobStateMap: jobs}, jobs,
		},
		"CancelTransformJob": {
			func(s *Session) (interface{}, error) { return noResult(s.CancelTransformJob(id)) },
			&rpc.CancelTransformJobReq{SessionId: 1, JobId: id},
			ok(), nil,
		},
	}
}

func TestRequests(t *testing.T) {
	for name, test := range requestTests(t) {
		test := test
		t.Run(name, func(t *testing.T) {
			server := startFakeServer(t, 1)
			session := openSession(t, server)

			server.handle = func(req interface{}) (interface{}, error) {
				if !reflect.DeepEqual(req, test.req) {
					t.Errorf("got request  %v\nwant request %v", req, test.req)
				}
				return test.resp, nil
			}
			result, err := test.call(session)
			must(t, err)
			equal(t, result, test.result)

			// IGinX refuses it
			server.handle = func(interface{}) (interface{}, error) {
				if _, isStatus := test.resp.(*rpc.Status); isStatus {
					return failure(400, "no way"), nil
				}
				resp := reflect.New(reflect.TypeOf(test.resp).Elem())
				resp.Elem().FieldByName("Status").Set(reflect.ValueOf(failure(400, "no way")))
				return resp.Interface(), nil
			}
			var statusErr *StatusError
			if _, err = test.call(session); !errors.As(err, &statusErr) || statusErr.Code != 400 || statusErr.Message != "no way" {
				t.Fatalf("unexpected error of a refused request: %v", err)
			}

			// the connection fails while waiting for the answer
			server.handle = func(interface{}) (interface{}, error) {
				server.dropConnections()
				return nil, errors.New("not received by the client")
			}
			if _, err = test.call(session); err == nil || errors.As(err, &statusErr) || session.isUsable() {
				t.Fatalf("unexpected error after losing the connection: %v", err)
			}

			must(t, session.Close())
			if _, err = test.call(session); !errors.Is(err, ErrSessionClosed) {
				t.Fatalf("unexpected error of a closed session: %v", err)
			}
		})
	}
}

// TestAllRequestsAreSupported fails if IGinX got a new request that the client neither supports
// nor leaves out on purpose.
func TestAllRequestsAreSupported(t *testing.T) {
	supported := map[string]bool{
		"OpenSession": true, "CloseSession": true, // see session_test.go
		"LoadUDF": true, // see TestRegisterTask
		// the Session of the Java client does not send these either, most are available as SQL
		"AlterStorageEngine": false, "RegisterTask": false, "DropTask": false, "GetRegisterTaskInfo": false,
		"DebugInfo": false, "ShowSessionID": false, "ShowRules": false, "SetRules": false,
	}
	tested := map[reflect.Type]bool{}
	for _, test := range requestTests(t) {
		tested[reflect.TypeOf(test.req)] = true
	}
	service := reflect.TypeOf((*rpc.IService)(nil)).Elem()
	for i := 0; i < service.NumMethod(); i++ {
		method := service.Method(i)
		if _, known := supported[method.Name]; !known && !tested[method.Type.In(1)] {
			t.Errorf("%s is not supported", method.Name)
		}
	}
}

func TestLogin(t *testing.T) {
	server := startFakeServer(t, 1)
	host, port := server.address()
	session := NewSession(host, port, "user", "secret")
	must(t, session.Open())
	defer session.Close()
	if server.login.GetUsername() != "user" || server.login.GetPassword() != "secret" ||
		session.GetUsername() != "user" || session.GetPassword() != "secret" {
		t.Fatalf("unexpected login: %v", server.login)
	}
	if server.login.GetProtocolVersion() != rpc.PROTOCOL_VERSION {
		t.Fatalf("unexpected protocol version: %v", server.login)
	}
	must(t, session.Open()) // does nothing
	if opened, _ := server.sessions(); len(opened) != 1 {
		t.Fatalf("opened %v", opened)
	}

	server.setOpenStatus(failure(400, "wrong password"))
	refused := NewSession(host, port, "user", "guess")
	var statusErr *StatusError
	if err := refused.Open(); !errors.As(err, &statusErr) || !refused.IsClosed() {
		t.Fatalf("unexpected error: %v", err)
	}
	server.stop()
	if err := refused.Open(); err == nil || errors.As(err, &statusErr) || !refused.IsClosed() {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := NewSessionWithDefaultUser(host, "no port").Open(); err == nil {
		t.Fatal("expected an error")
	}
}

func TestAddStorageEngineInvalid(t *testing.T) {
	session := NewSessionWithDefaultUser("127.0.0.1", "1")
	for _, engine := range [][2]string{{"port", "filesystem"}, {"1", "paper"}} {
		if err := session.AddStorageEngine("h", engine[0], engine[1], nil); err == nil || errors.Is(err, ErrSessionClosed) {
			t.Errorf("%v: unexpected error: %v", engine, err)
		}
	}
}

// Statements that IGinX cannot parse are answered with a message instead of a failure status.
func TestParseErrors(t *testing.T) {
	server := startFakeServer(t, 1)
	session := openSession(t, server)
	message := "line 1: what?"
	server.handle = func(req interface{}) (interface{}, error) {
		if _, isLoad := req.(*rpc.LoadCSVReq); isLoad {
			return &rpc.LoadCSVResp{Status: ok(), ParseErrorMsg: &message}, nil
		}
		return &rpc.ExecuteSqlResp{Status: ok(), ParseErrorMsg: &message}, nil
	}
	_, commitErr := session.CommitTransformJob("?")
	_, _, loadErr := session.ExecuteLoadCSV("?", "f")
	for _, err := range []error{commitErr, loadErr, session.ExecuteRegisterTask("?")} {
		if err == nil || err.Error() != message {
			t.Errorf("unexpected error: %v", err)
		}
	}
	dataSet, err := session.ExecuteSQL("?")
	must(t, err)
	equal(t, dataSet.GetParseErrorMsg(), message)

	// a statement of another kind
	server.handle = func(interface{}) (interface{}, error) { return &rpc.ExecuteSqlResp{Status: ok()}, nil }
	if _, err = session.CommitTransformJob("SELECT 1;"); err == nil {
		t.Error("expected an error")
	}
	if err = session.ExecuteRegisterTask("SELECT 1;"); err == nil {
		t.Error("expected an error")
	}
}

// Every goroutine has to get the answer to its own request.
func TestSessionIsSharedByGoroutines(t *testing.T) {
	server := startFakeServer(t, 1)
	server.handle = func(req interface{}) (interface{}, error) {
		num := int64(len(req.(*rpc.ExecuteSqlReq).Statement))
		return &rpc.ExecuteSqlResp{Status: ok(), Type: rpc.SqlType_CountPoints, PointsNum: &num}, nil
	}
	session := openSession(t, server)
	var group sync.WaitGroup
	for i := 1; i <= 20; i++ {
		group.Add(1)
		go func(length int) {
			defer group.Done()
			for j := 0; j < 20; j++ {
				dataSet, err := session.ExecuteSQL(string(make([]byte, length)))
				if err != nil || dataSet.GetPointsNum() != int64(length) {
					t.Errorf("request %d got %v, %v", length, dataSet, err)
					return
				}
			}
		}(i)
	}
	group.Wait()
}
