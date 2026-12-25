package client

import (
	"io"
	"math"
	"os"
	"testing"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

// sampleValues has the values of each type that are the most likely to get lost on the way.
var sampleValues = map[rpc.DataType][]interface{}{
	rpc.DataType_BOOLEAN: {true, false},
	rpc.DataType_INTEGER: {int32(0), int32(-1), int32(math.MinInt32), int32(math.MaxInt32)},
	rpc.DataType_LONG:    {int64(0), int64(-1), int64(math.MinInt64), int64(math.MaxInt64)},
	rpc.DataType_FLOAT:   {float32(0), float32(-1.5), float32(math.MaxFloat32), float32(math.SmallestNonzeroFloat32)},
	rpc.DataType_DOUBLE:  {0.0, -1.5, math.MaxFloat64, math.SmallestNonzeroFloat64},
	rpc.DataType_BINARY:  {"", "a", "中文 🙂", "\x00\xff\xfe\n,\"'"},
}

func TestValuesRoundTrip(t *testing.T) {
	for dataType, values := range sampleValues {
		withNulls := []interface{}{nil}
		types := []rpc.DataType{dataType}
		for _, value := range values {
			withNulls = append(withNulls, value, nil)
			types = append(types, dataType, dataType)
		}
		column, err := ColumnValuesToBytes(withNulls, dataType)
		must(t, err)
		row, err := RowValuesToBytes(withNulls, types)
		must(t, err)
		equal(t, row, column) // nulls take no space
		equal(t, GetValueByDataTypeList(row, types[:len(values)]), values)

		// a wrong type is an error for all but the values of the type
		for otherType, others := range sampleValues {
			_, columnErr := ColumnValuesToBytes(others, dataType)
			_, rowErr := RowValuesToBytes(others[:1], types[:1])
			if want := otherType != dataType; (columnErr != nil) != want || (rowErr != nil) != want {
				t.Errorf("%s as %s: %v, %v", otherType, dataType, columnErr, rowErr)
			}
		}
	}
	if _, err := ColumnValuesToBytes([]interface{}{int64(1)}, rpc.DataType(99)); err == nil {
		t.Error("expected an error for an unknown type")
	}
	if _, err := RowValuesToBytes([]interface{}{int64(1)}, []rpc.DataType{99}); err == nil {
		t.Error("expected an error for an unknown type")
	}
}

func TestBytesAsBinary(t *testing.T) {
	want, err := ColumnValuesToBytes([]interface{}{"\x00\xff"}, rpc.DataType_BINARY)
	must(t, err)
	got, err := ColumnValuesToBytes([]interface{}{[]byte{0, 255}}, rpc.DataType_BINARY)
	must(t, err)
	equal(t, got, want)
	got, err = RowValuesToBytes([]interface{}{[]byte{0, 255}}, []rpc.DataType{rpc.DataType_BINARY})
	must(t, err)
	equal(t, got, want)
}

func TestBitmap(t *testing.T) {
	for _, size := range []int{0, 1, 7, 8, 9, 64, 65} {
		bitmap := NewBitmap(size)
		equal(t, bitmap.GetSize(), size)
		equal(t, len(bitmap.GetBitmap()), (size+7)/8)
		for i := 0; i < size; i += 3 {
			must(t, bitmap.Mark(i))
		}
		read := NewBitmapWithBuf(size, bitmap.GetBitmap())
		for i := 0; i < size; i++ {
			marked, err := read.Get(i)
			must(t, err)
			equal(t, marked, i%3 == 0)
		}
		for _, i := range []int{-1, size} {
			if _, err := read.Get(i); err == nil || bitmap.Mark(i) == nil {
				t.Errorf("expected an error for %d of %d", i, size)
			}
		}
	}
}

func clusterInfoResp() *rpc.GetClusterInfoResp {
	none, prefix := "null", "p"
	return &rpc.GetClusterInfoResp{
		Status:     ok(),
		IginxInfos: []*rpc.IginxInfo{{ID: 1, IP: "h1", Port: 6888, Connectable: "true"}},
		StorageEngineInfos: []*rpc.StorageEngineInfo{
			{ID: 2, IP: "h2", Port: 6668, Type: rpc.StorageEngineType_filesystem, Connectable: "false", SchemaPrefix: &none, DataPrefix: &prefix},
		},
		MetaStorageInfos: []*rpc.MetaStorageInfo{{IP: "h3", Port: 2181, Type: "zookeeper"}},
	}
}

func clusterInfo() *ClusterInfo {
	return &ClusterInfo{
		iginxInfo:         []IginxInfo{{Id: 1, Ip: "h1", Port: 6888, Connectable: "true"}},
		storageEngineInfo: []StorageEngineInfo{{Id: 2, Ip: "h2", Port: 6668, Type: "filesystem", Connectable: "false", DataPrefix: "p"}},
		metaStorageInfo:   []MetaStorageInfo{{Ip: "h3", Port: 2181, Type: "zookeeper"}},
	}
}

func TestClusterInfo(t *testing.T) {
	info := NewClusterInfoWithResp(clusterInfoResp())
	equal(t, info, clusterInfo())
	if len(info.GetIginxInfos()) != 1 || len(info.GetStorageEngineInfos()) != 1 || len(info.GetMetaStorageInfos()) != 1 ||
		info.IsUseLocalMetaStorage() || info.GetLocalMetaStorageInfo() != nil {
		t.Fatalf("unexpected info: %v", info)
	}

	resp := clusterInfoResp()
	resp.MetaStorageInfos, resp.LocalMetaStorageInfo = nil, &rpc.LocalMetaStorageInfo{Path: "/meta"}
	info = NewClusterInfoWithResp(resp)
	if !info.IsUseLocalMetaStorage() || info.GetLocalMetaStorageInfo().GetPath() != "/meta" || len(info.GetMetaStorageInfos()) != 0 {
		t.Fatalf("unexpected info: %v", info)
	}
	equal(t, info.ToString(), "Iginx info:\nId: 1, Ip: h1, Port: 6888\n"+
		"Storage engine info:\nId: 2, Ip: h2, Port: 6668, Type: filesystem\nLocal meta storage info:\n/meta\n")
}

func TestSQLDataSet(t *testing.T) {
	var (
		types    = []rpc.DataType{rpc.DataType_LONG}
		keys, _  = TimestampsToBytes([]int64{1})
		row, bit = encodeRow(t, types, int64(5))
		tags     = []map[string]string{{"k": "v"}}
		tasks    = []*rpc.RegisterTaskInfo{{Name: "f", ClassName: "C", FileName: "f.py", Type: rpc.UDFType_UDAF}}
		cluster  = clusterInfoResp()
		replicas = int32(2)
		num      = int64(9)
		path     = "path"
		state    = rpc.JobState_JOB_RUNNING
		jobs     = map[rpc.JobState][]int64{state: {9}}
		configs  = map[string]string{"k": "v"}
		rules    = map[string]bool{"r": true}
		read     = []rpc.AuthType{rpc.AuthType_Read}
	)
	for _, test := range []struct {
		resp *rpc.ExecuteSqlResp
		get  func(s *SQLDataSet) interface{}
		want interface{}
	}{
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_GetReplicaNum, ReplicaNum: &replicas}, func(s *SQLDataSet) interface{} { return s.GetReplicaNum() }, replicas},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_CountPoints, PointsNum: &num}, func(s *SQLDataSet) interface{} { return s.GetPointsNum() }, num},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowColumns, Paths: []string{"a"}, DataTypeList: types}, func(s *SQLDataSet) interface{} { return s.GetTimeSeries() }, []*TimeSeries{{"a", rpc.DataType_LONG}}},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowClusterInfo, IginxInfos: cluster.IginxInfos, StorageEngineInfos: cluster.StorageEngineInfos, MetaStorageInfos: cluster.MetaStorageInfos}, func(s *SQLDataSet) interface{} { return s.GetClusterInfo() }, clusterInfo()},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_Query, Paths: []string{"a"}, TagsList: tags, DataTypeList: types, QueryDataSet: &rpc.QueryDataSet{Keys: keys, ValuesList: [][]byte{row}, BitmapList: [][]byte{bit}}}, func(s *SQLDataSet) interface{} { return s.GetQueryDataSet() },
			&QueryDataSet{Paths: []string{"a"}, TagsList: tags, Types: types, Timestamps: []int64{1}, Values: [][]interface{}{{int64(5)}}}},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowRegisterTask, RegisterTaskInfos: tasks}, func(s *SQLDataSet) interface{} { return s.GetRegisterTasks() }, tasks},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_CommitTransformJob, JobId: &num, JobYamlPath: &path}, func(s *SQLDataSet) interface{} { return []interface{}{s.GetJobId(), s.GetJobYamlPath()} }, []interface{}{num, path}},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowJobStatus, JobState: &state}, func(s *SQLDataSet) interface{} { return s.GetJobState() }, state},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowEligibleJob, JobStateMap: jobs}, func(s *SQLDataSet) interface{} { return s.GetJobStateMap() }, jobs},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowConfig, Configs: configs}, func(s *SQLDataSet) interface{} { return s.GetConfigs() }, configs},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_LoadCsv, LoadCsvPath: &path}, func(s *SQLDataSet) interface{} { return s.GetLoadCsvPath() }, path},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_RegisterTask, UDFModulePath: &path}, func(s *SQLDataSet) interface{} { return s.GetUDFModulePath() }, path},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowSessionID, SessionIDList: []int64{1, 2}}, func(s *SQLDataSet) interface{} { return s.GetSessionIDs() }, []int64{1, 2}},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowRules, Rules: rules}, func(s *SQLDataSet) interface{} { return s.GetRules() }, rules},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_ShowUser, Usernames: []string{"u"}, UserTypes: []rpc.UserType{rpc.UserType_Administrator}, Auths: [][]rpc.AuthType{read}}, func(s *SQLDataSet) interface{} { return s.GetUsers() }, []User{{"u", rpc.UserType_Administrator, read}}},
		{&rpc.ExecuteSqlResp{Type: rpc.SqlType_Insert, ParseErrorMsg: &path}, func(s *SQLDataSet) interface{} { return s.GetParseErrorMsg() }, path},
	} {
		dataSet := NewSQLDataSet(test.resp)
		t.Run(test.resp.Type.String(), func(t *testing.T) { equal(t, test.get(dataSet), test.want) })
		if dataSet.IsQuery() != (test.resp.Type == rpc.SqlType_Query) {
			t.Errorf("%s: IsQuery is wrong", test.resp.Type)
		}
	}
}

func TestTimeSeries(t *testing.T) {
	series := NewTimeSeries("a.b", rpc.DataType_DOUBLE)
	equal(t, series.GetPath(), "a.b")
	equal(t, series.GetType(), rpc.DataType_DOUBLE)
	equal(t, series.ToString(), "Path: a.b, Type: DOUBLE")
}

// printed returns what a function writes to the standard output.
func printed(t *testing.T, print func()) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	must(t, err)
	stdout := os.Stdout
	os.Stdout = writer
	print() // little enough to fit into the buffer of the pipe
	os.Stdout = stdout
	must(t, writer.Close())
	output, err := io.ReadAll(reader)
	must(t, err)
	return string(output)
}

func TestPrint(t *testing.T) {
	const line = "-------------------------------------\n"
	query := &QueryDataSet{Paths: []string{"a", "b"}, Timestamps: []int64{1, 2}, Values: [][]interface{}{{"x", nil}, {"y", 2.5}}}
	equal(t, printed(t, query.PrintDataSet), "Start print data set\n"+line+"Time a b \n1 x <nil> \n2 y 2.5 \n"+line+"\n")

	aggregate := &AggregateQueryDataSet{Paths: []string{"a", "b"}, AggregateType: rpc.AggregateType_SUM, Values: []interface{}{int64(1), 2.5}}
	equal(t, printed(t, aggregate.PrintDataSet), "Start print aggregate data set\n"+line+"SUM(a) SUM(b) \n1 2.5 \n"+line+"\n")

	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_BINARY}
	row1, bitmap1 := encodeRow(t, types, int64(1), "x")
	row2, bitmap2 := encodeRow(t, types, int64(2), nil)
	// the session is closed, so the rest of the rows cannot be fetched
	stream := NewStreamDataSet(NewSessionWithDefaultUser("h", "1"), 2, 1, []string{"key", "a"}, types, [][]byte{row1, row2}, [][]byte{bitmap1, bitmap2})
	equal(t, printed(t, stream.PrintDataSet), "Start print stream data set\n"+line+
		"key a \n1 x \n2 <nil> \nfail to fetch stream data: session is closed\n"+line+"\n")

	info := clusterInfo()
	equal(t, printed(t, info.PrintInfo), "Iginx info:\nId: 1, Ip: h1, Port: 6888\n"+
		"Storage engine info:\nId: 2, Ip: h2, Port: 6668, Type: filesystem\nMeta storage info:\nIp: h3, Port: 2181, Type: zookeeper\n\n")
}
