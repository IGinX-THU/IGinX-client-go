package client

import (
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

// The integration tests need an IGinX, whose address is given by the environment variable
// IGINX_TEST_ADDRESS, such as 127.0.0.1:6888. They are skipped without it. If it runs on another
// host, the tests of features that need to share files with it are skipped.
// They only touch columns, users, functions and storage engines whose names start with "gotest".

func integrationAddress(t *testing.T) (host, port string) {
	t.Helper()
	address := os.Getenv("IGINX_TEST_ADDRESS")
	if address == "" {
		t.Skip("IGINX_TEST_ADDRESS is not set")
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	return host, port
}

// integrationSession returns a session, and a prefix for paths that has no columns yet.
func integrationSession(t *testing.T) (session *Session, prefix string) {
	t.Helper()
	host, port := integrationAddress(t)
	session = NewSessionWithDefaultUser(host, port)
	must(t, session.Open())
	prefix = "gotest_" + strings.ToLower(strings.TrimPrefix(t.Name(), "TestIntegration"))
	must(t, session.DeleteTimeSeries(prefix+".*"))
	t.Cleanup(func() {
		if err := session.DeleteTimeSeries(prefix + ".*"); err != nil {
			t.Error(err)
		}
		if err := session.Close(); err != nil {
			t.Error(err)
		}
	})
	return session, prefix
}

func needSameHost(t *testing.T, session *Session) {
	t.Helper()
	if !isLocalHost(session.GetHost()) {
		t.Skip("IGinX runs on another host")
	}
}

// needFix skips a test that a bug of IGinX v0.9.0, which later versions do not have, makes fail.
func needFix(t *testing.T, bug string) {
	t.Helper()
	if os.Getenv("IGINX_TEST_VERSION") == "v0.9.0" {
		t.Skip("bug of IGinX v0.9.0: " + bug)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func equal(t *testing.T, got, want interface{}) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %v\nwant %v", got, want)
	}
}

func execute(t *testing.T, session *Session, sql string) *SQLDataSet {
	t.Helper()
	dataSet, err := session.ExecuteSQL(sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	if dataSet.GetParseErrorMsg() != "" {
		t.Fatalf("%s: %s", sql, dataSet.GetParseErrorMsg())
	}
	return dataSet
}

func TestIntegrationInsertAndQuery(t *testing.T) {
	session, prefix := integrationSession(t)
	paths := []string{prefix + ".s", prefix + ".i", prefix + ".l", prefix + ".f", prefix + ".d", prefix + ".b"}
	types := []rpc.DataType{rpc.DataType_BINARY, rpc.DataType_INTEGER, rpc.DataType_LONG, rpc.DataType_FLOAT, rpc.DataType_DOUBLE, rpc.DataType_BOOLEAN}
	row := func(key int) []interface{} {
		return []interface{}{"v" + strconv.Itoa(key), int32(key), int64(key), float32(key), float64(key), key%2 == 0}
	}
	columns := func(keys ...int) [][]interface{} {
		ret := make([][]interface{}, len(paths))
		for _, key := range keys {
			for i, value := range row(key) {
				ret[i] = append(ret[i], value)
			}
		}
		return ret
	}

	must(t, session.InsertRowRecords(paths, []int64{2, 1}, [][]interface{}{row(2), row(1)}, types, nil))
	must(t, session.InsertColumnRecords(paths, []int64{4, 3}, columns(4, 3), types, nil))
	withNull := row(5)
	withNull[1] = nil
	must(t, session.InsertNonAlignedRowRecords(paths, []int64{5}, [][]interface{}{withNull}, types, nil))
	must(t, session.InsertNonAlignedColumnRecords(paths, []int64{6}, columns(6), types, nil))

	dataSet, err := session.Query(paths, 0, 100, nil)
	must(t, err)
	equal(t, dataSet.Timestamps, []int64{1, 2, 3, 4, 5, 6})
	for i, values := range dataSet.Values {
		got := map[string]interface{}{}
		for j, value := range values {
			got[dataSet.Paths[j]] = value
		}
		want := map[string]interface{}{}
		for j, value := range row(i + 1) {
			want[paths[j]] = value
		}
		if i == 4 {
			want[paths[1]] = nil
		}
		equal(t, got, want)
	}

	l := []string{prefix + ".l"}
	aggregate, err := session.AggregateQuery(l, 2, 5, rpc.AggregateType_SUM, nil)
	must(t, err)
	equal(t, aggregate.Values, []interface{}{int64(9)})
	downSample, err := session.DownSampleQuery(l, 0, 8, rpc.AggregateType_MAX, 4, nil)
	must(t, err)
	if len(downSample.Values) != 2 {
		t.Fatalf("unexpected windows: %v %v", downSample.Paths, downSample.Values)
	}
	last, err := session.LastQuery(l, 0, nil)
	must(t, err)
	equal(t, last.Timestamps, []int64{6})

	must(t, session.DeleteData(l[0], 1, 6, nil))
	dataSet, err = session.Query(l, 0, 100, nil)
	must(t, err)
	equal(t, dataSet.Timestamps, []int64{6})

	dataSet, err = session.Query([]string{prefix + ".missing"}, 0, 100, nil)
	must(t, err)
	equal(t, len(dataSet.Values), 0)
}

func TestIntegrationTimePrecision(t *testing.T) {
	session, prefix := integrationSession(t)
	paths, types := []string{prefix + ".a"}, []rpc.DataType{rpc.DataType_LONG}
	ms := WithTimePrecision(rpc.TimePrecision_MS)

	must(t, session.InsertRowRecords(paths, []int64{1, 2}, [][]interface{}{{int64(1)}, {int64(2)}}, types, nil, ms))
	must(t, session.InsertColumnRecords(paths, []int64{3}, [][]interface{}{{int64(3)}}, types, nil, ms))
	must(t, session.InsertNonAlignedRowRecords(paths, []int64{4}, [][]interface{}{{int64(4)}}, types, nil, ms))
	must(t, session.InsertNonAlignedColumnRecords(paths, []int64{5}, [][]interface{}{{int64(5)}}, types, nil, ms))

	dataSet, err := session.Query(paths, 0, math.MaxInt64, nil)
	must(t, err)
	equal(t, dataSet.Timestamps, []int64{1e6, 2e6, 3e6, 4e6, 5e6})
	dataSet, err = session.Query(paths, 2, 4, nil, ms)
	must(t, err)
	equal(t, dataSet.Timestamps, []int64{2e6, 3e6})
	aggregate, err := session.AggregateQuery(paths, 2, 4, rpc.AggregateType_SUM, nil, ms)
	must(t, err)
	equal(t, aggregate.Values, []interface{}{int64(5)})
	downSample, err := session.DownSampleQuery(paths, 0, 6, rpc.AggregateType_COUNT, 3, nil, ms)
	must(t, err)
	equal(t, len(downSample.Values), 2)
	last, err := session.LastQuery(paths, 6, nil, ms)
	must(t, err)
	equal(t, len(last.Values), 0)
}

func TestIntegrationTags(t *testing.T) {
	session, prefix := integrationSession(t)
	path := prefix + ".a"
	// the same path four times: the values must not be mixed up
	tags := []map[string]string{{"k1": "v1", "k2": "v2"}, {"k1": "v1"}, {"k1": "v3"}, {}}
	paths := []string{path, path, path, path}
	types := []rpc.DataType{rpc.DataType_LONG, rpc.DataType_LONG, rpc.DataType_LONG, rpc.DataType_LONG}
	must(t, session.InsertColumnRecords(paths, []int64{1}, [][]interface{}{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}}, types, tags))

	query := func(group map[string][]string, options ...QueryOption) []int64 {
		t.Helper()
		dataSet, err := session.Query([]string{path}, 0, 10, group, options...)
		must(t, err)
		var values []int64
		if len(dataSet.Values) > 0 {
			for i, value := range dataSet.Values[0] {
				values = append(values, value.(int64))
				if want := tags[value.(int64)-1]; len(dataSet.TagsList[i])+len(want) != 0 && !reflect.DeepEqual(dataSet.TagsList[i], want) {
					t.Fatalf("value %v has tags %v instead of %v", value, dataSet.TagsList[i], want)
				}
			}
		}
		sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
		return values
	}
	list := func(groups ...map[string][]string) TagOption { return WithTagsList(groups) }

	equal(t, query(nil), []int64{1, 2, 3, 4})
	equal(t, query(map[string][]string{"k1": {"v1"}}), []int64{1, 2})
	equal(t, query(nil, list(map[string][]string{"k2": {"v2"}}, map[string][]string{"k1": {"v3"}})), []int64{1, 3})
	equal(t, query(nil, list(map[string][]string{"k1": {"v1"}}, map[string][]string{"k2": {"v2"}}), WithTagFilterType(rpc.TagFilterType_And)), []int64{1})
	equal(t, query(nil, list(map[string][]string{"k1": {"v1"}}), WithTagFilterType(rpc.TagFilterType_Precise)), []int64{2})
	equal(t, query(nil, WithTagFilterType(rpc.TagFilterType_WithoutTag)), []int64{4})

	must(t, session.DeleteData(path, 0, 10, nil, list(map[string][]string{"k1": {"v1"}}), WithTagFilterType(rpc.TagFilterType_Precise)))
	equal(t, query(nil), []int64{1, 3, 4})
	must(t, session.DeleteTimeSeries(path, list(map[string][]string{"k2": {"v2"}}, map[string][]string{"k1": {"v3"}})))
	equal(t, query(nil), []int64{4})
}

func TestIntegrationSQL(t *testing.T) {
	session, prefix := integrationSession(t)
	execute(t, session, "INSERT INTO "+prefix+" (key, a, b) VALUES (1, 1, 'x'), (2, 2, 'y');")

	equal(t, len(execute(t, session, "SHOW COLUMNS "+prefix+".*;").GetTimeSeries()), 2)
	equal(t, execute(t, session, "SELECT a FROM "+prefix+";").GetQueryDataSet().Timestamps, []int64{1, 2})
	equal(t, execute(t, session, "SELECT a FROM "+prefix+" WHERE a > 5;").GetQueryDataSet().Values, [][]interface{}(nil))
	if num := execute(t, session, "COUNT POINTS;").GetPointsNum(); num < 4 {
		t.Fatalf("%d points", num)
	}
	num, err := session.GetReplicaNum()
	must(t, err)
	equal(t, execute(t, session, "SHOW REPLICA NUMBER;").GetReplicaNum(), num)
	if configs := execute(t, session, "SHOW CONFIG;").GetConfigs(); configs["port"] != session.GetPort() {
		t.Fatalf("unexpected configs: %v", configs)
	}
	if rules := execute(t, session, "SHOW RULES;").GetRules(); len(rules) == 0 {
		t.Fatal("no rules")
	}
	found := false
	for _, id := range execute(t, session, "SHOW SESSIONID;").GetSessionIDs() {
		found = found || id == session.GetSessionId()
	}
	equal(t, found, true)

	info, err := session.GetClusterInfo()
	must(t, err)
	equal(t, execute(t, session, "SHOW CLUSTER INFO;").GetClusterInfo(), info)
	if len(info.GetIginxInfos()) == 0 || len(info.GetStorageEngineInfos()) == 0 || info.GetStorageEngineInfos()[0].Type == "" ||
		info.IsUseLocalMetaStorage() == (len(info.GetMetaStorageInfos()) > 0) {
		t.Fatalf("unexpected cluster info: %s", info.ToString())
	}

	if _, err = session.ExecuteSQL("SELECT;"); err == nil {
		t.Fatal("expected an error")
	}
}

func TestIntegrationStream(t *testing.T) {
	session, prefix := integrationSession(t)
	insert := "INSERT INTO " + prefix + " (key, a) VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5);"
	execute(t, session, insert)
	t.Run("statement without rows", func(t *testing.T) {
		needFix(t, "fails for statements that return no rows")
		dataSet, err := session.ExecuteQuery(insert)
		must(t, err)
		equal(t, dataSet.HasMore(), false)
		must(t, dataSet.Err())
	})

	for _, fetchSize := range []int32{1, 2, 5, 100} {
		dataSet, err := session.ExecuteQueryWithFetchSize("SELECT a FROM "+prefix+";", fetchSize)
		must(t, err)
		equal(t, dataSet.GetColumnList(), []string{"key", prefix + ".a"})
		equal(t, dataSet.GetDataTypeList(), []rpc.DataType{rpc.DataType_LONG, rpc.DataType_LONG})
		for i := int64(1); i <= 5; i++ {
			equal(t, dataSet.NextRow(), []interface{}{i, i})
		}
		equal(t, dataSet.HasMore(), false)
		must(t, dataSet.Err())
		must(t, dataSet.Close())
	}

	dataSet, err := session.ExecuteQuery("SELECT a FROM " + prefix + ` INTO OUTFILE "out.csv" AS CSV WITH HEADER;`)
	must(t, err)
	if export := dataSet.GetExportCSV(); export == nil || export.ExportCsvPath != "out.csv" || !export.IsExportHeader {
		t.Fatalf("unexpected export: %v", export)
	}
	must(t, dataSet.Close())
	dataSet, err = session.ExecuteQuery("SELECT a FROM " + prefix + ` INTO OUTFILE "out" AS STREAM;`)
	must(t, err)
	equal(t, dataSet.GetExportStreamDir(), "out")
	must(t, dataSet.Close())
}

func TestIntegrationLoadCSV(t *testing.T) {
	session, prefix := integrationSession(t)
	statement := `LOAD DATA FROM INFILE "local.csv" AS CSV INTO ` + prefix + ` (key, a, b);`
	equal(t, execute(t, session, statement).GetLoadCsvPath(), "local.csv")

	name := fmt.Sprintf("gotest-%d-%d.csv", session.GetSessionId(), time.Now().UnixNano())
	defer os.Remove(filepath.Join(os.TempDir(), name)) // IGinX keeps it, if this is where it puts it
	offset := int64(0)
	for _, data := range []string{"1,10,x\n2,2", "0,y\n"} { // the chunks do not end with a line
		must(t, session.UploadFileChunk(&rpc.FileChunk{FileName: name, Offset: offset, Data: []byte(data), ChunkSize: int64(len(data))}))
		offset += int64(len(data))
	}
	columns, num, err := session.ExecuteLoadCSV(statement, name)
	must(t, err)
	sort.Strings(columns)
	equal(t, columns, []string{prefix + ".a", prefix + ".b"})
	equal(t, num, int64(2))
	equal(t, execute(t, session, "SELECT b FROM "+prefix+";").GetQueryDataSet().Values, [][]interface{}{{"x"}, {"y"}})
}

func TestIntegrationLoadCSVHeader(t *testing.T) {
	session, prefix := integrationSession(t)
	needFix(t, "the first key header is the row key")
	for i, content := range []string{"key,key,v\n1,100,x\n2,200,y\n", "`key`,key,v\n100,1,x\n200,2,y\n"} {
		target := fmt.Sprintf("%s.t%d", prefix, i)
		statement := `LOAD DATA FROM INFILE "local.csv" AS CSV INTO ` + target + `;`
		name := fmt.Sprintf("gotest-%d-%d.csv", session.GetSessionId(), time.Now().UnixNano())
		defer os.Remove(filepath.Join(os.TempDir(), name))
		must(t, session.UploadFileChunk(&rpc.FileChunk{FileName: name, Data: []byte(content), ChunkSize: int64(len(content))}))
		columns, num, err := session.ExecuteLoadCSV(statement, name)
		must(t, err)
		sort.Strings(columns)
		equal(t, columns, []string{target + ".key", target + ".v"})
		equal(t, num, int64(2))
		rows := execute(t, session, "SELECT `key`, v FROM "+target+";").GetQueryDataSet()
		equal(t, rows.Timestamps, []int64{1, 2})
	}
}

func TestIntegrationUsers(t *testing.T) {
	session, _ := integrationSession(t)
	name := "gotest_user"
	_ = session.DeleteUser(name)
	must(t, session.AddUser(name, "first", []rpc.AuthType{rpc.AuthType_Read}))
	defer session.DeleteUser(name)

	users, err := session.GetUsers(name)
	must(t, err)
	equal(t, users, []User{{Username: name, Type: rpc.UserType_OrdinaryUser, Auths: []rpc.AuthType{rpc.AuthType_Read}}})
	t.Run("SHOW USER", func(t *testing.T) {
		needFix(t, "SHOW USER returns all users")
		equal(t, execute(t, session, "SHOW USER "+name+";").GetUsers(), users)
	})

	login := func(password string) error {
		user := NewSession(session.GetHost(), session.GetPort(), name, password)
		if err := user.Open(); err != nil {
			return err
		}
		return user.Close()
	}
	must(t, session.UpdateUser(name, "", []rpc.AuthType{rpc.AuthType_Write})) // keeps the password
	must(t, login("first"))
	must(t, session.UpdateUser(name, "second", nil)) // keeps the permissions
	must(t, login("second"))
	if login("first") == nil {
		t.Fatal("the password was not changed")
	}
	users, err = session.GetUsers(name)
	must(t, err)
	equal(t, users[0].Auths, []rpc.AuthType{rpc.AuthType_Write})

	must(t, session.DeleteUser(name))
	all, err := session.GetUsers()
	must(t, err)
	for _, user := range all {
		if user.Username == name {
			t.Fatal("the user was not deleted")
		}
	}
}

// writePython writes the files of the Python functions the tests use to the working directory.
func writePython(t *testing.T) {
	t.Helper()
	cwd, err := os.Getwd()
	must(t, err)
	must(t, os.Chdir(t.TempDir()))
	t.Cleanup(func() { _ = os.Chdir(cwd) }) // before the directory is removed
	// The first two rows of the data are the names and the types of the columns, the first column is
	// the key. IGinX only returns the columns that are named like a call of the function.
	const plus = `
class Plus:
    def transform(self, data, args, kvargs):
        names = data[0][:1] + ["plus(" + name + ")" for name in data[0][1:]]
        return [names, data[1]] + [row[:1] + [value + NUMBER for value in row[1:]] for row in data[2:]]
`
	for name, content := range map[string]string{
		"gotest_plus.py":                "NUMBER = 1\n" + plus,
		"gotest_module/__init__.py":     "",
		"gotest_module/sub/__init__.py": "NUMBER = 100\n",
		"gotest_module/sub/plus.py":     "from gotest_module.sub import NUMBER\n" + plus,
		"gotest_transform.py": `
class Plus:
    def transform(self, rows):
        return rows[:1] + [row[:1] + [value + 1 for value in row[1:]] for row in rows[1:]]
`,
	} {
		must(t, os.MkdirAll(filepath.Dir(name), 0o755))
		must(t, os.WriteFile(name, []byte(content), 0o644))
	}
}

func functions(t *testing.T, session *Session) map[string]string {
	t.Helper()
	names := map[string]string{}
	for _, task := range execute(t, session, "SHOW FUNCTIONS;").GetRegisterTasks() {
		names[task.Name] = task.FileName
	}
	return names
}

// register creates a function for the time of the test.
func register(t *testing.T, session *Session, name, statement string, isRemote bool) {
	t.Helper()
	if _, exists := functions(t, session)[name]; exists {
		execute(t, session, `DROP FUNCTION "`+name+`";`) // of a run that failed
	}
	must(t, session.ExecuteRegisterTaskWithRemote(statement, isRemote))
	t.Cleanup(func() {
		execute(t, session, `DROP FUNCTION "`+name+`";`)
		if _, exists := functions(t, session)[name]; exists {
			t.Error("the function was not dropped")
		}
	})
}

func TestIntegrationRegisterTask(t *testing.T) {
	session, prefix := integrationSession(t)
	writePython(t)
	execute(t, session, "INSERT INTO "+prefix+" (key, a) VALUES (1, 11), (2, 22);")

	for _, test := range []struct {
		class, path string
		plus        int64
	}{{"Plus", "gotest_plus.py", 1}, {"gotest_module.sub.plus.Plus", "gotest_module", 100}} {
		for _, isRemote := range []bool{false, true} {
			name := fmt.Sprintf("gotest_%d_%v", test.plus, isRemote)
			t.Run(name, func(t *testing.T) {
				if !isRemote {
					needSameHost(t, session)
				}
				register(t, session, name, fmt.Sprintf(`CREATE FUNCTION UDSF "%s" FROM "%s" IN "%s";`, name, test.class, test.path), isRemote)
				equal(t, functions(t, session)[name], test.path)
				dataSet := execute(t, session, fmt.Sprintf("SELECT %s(a) FROM %s;", name, prefix)).GetQueryDataSet()
				equal(t, dataSet.Paths, []string{name + "(" + prefix + ".a)"})
				equal(t, dataSet.Values, [][]interface{}{{11 + test.plus}, {22 + test.plus}})
			})
		}
	}

	// sends the file if it has to
	name := "gotest_automatic"
	must(t, session.ExecuteRegisterTask(`CREATE FUNCTION UDSF "`+name+`" FROM "Plus" IN "gotest_plus.py";`))
	execute(t, session, `DROP FUNCTION "`+name+`";`)
	if err := session.ExecuteRegisterTask(`CREATE FUNCTION UDSF "gotest" FROM "A" IN "missing.py";`); !os.IsNotExist(err) {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestIntegrationTransform(t *testing.T) {
	session, prefix := integrationSession(t)
	needSameHost(t, session)
	execute(t, session, "INSERT INTO "+prefix+" (key, a) VALUES (1, 11), (2, 22);")
	dir := t.TempDir()
	query := "SELECT a FROM " + prefix + ";"
	tasks := []*rpc.TaskInfo{{TaskType: rpc.TaskType_SQL, DataFlowType: rpc.DataFlowType_STREAM, SqlList: []string{query}}}
	finish := func(id int64) {
		t.Helper()
		var state rpc.JobState
		for i := 0; i < 100; i++ {
			var err error
			state, err = session.QueryTransformJobStatus(id)
			must(t, err)
			if state == rpc.JobState_JOB_FINISHED {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("job %d is %s", id, state)
	}
	exported := func(file string, values ...string) {
		t.Helper()
		content, err := os.ReadFile(file)
		must(t, err)
		for _, value := range values {
			if !strings.Contains(string(content), value) {
				t.Fatalf("unexpected export: %s", content)
			}
		}
	}

	file := filepath.ToSlash(filepath.Join(dir, "tasks.txt"))
	id, err := session.CommitTransformTasks(tasks, rpc.ExportType_FILE, file, "", true)
	must(t, err)
	finish(id)
	exported(file, "11", "22")
	equal(t, execute(t, session, fmt.Sprintf("SHOW TRANSFORM JOB STATUS %d;", id)).GetJobState(), rpc.JobState_JOB_FINISHED)

	file = filepath.ToSlash(filepath.Join(dir, "yaml.txt"))
	yaml := filepath.ToSlash(filepath.Join(dir, "job.yaml"))
	must(t, os.WriteFile(yaml, []byte(fmt.Sprintf("taskList:\n- taskType: sql\n  timeout: 10000\n  sqlList:\n  - \"%s\"\nexportType: file\nexportFile: \"%s\"\n", query, file)), 0o644))
	id, err = session.CommitTransformJob(`COMMIT TRANSFORM JOB "` + yaml + `";`)
	must(t, err)
	finish(id)
	exported(file, "11", "22")

	writePython(t)
	register(t, session, "gotest_transform", `CREATE FUNCTION TRANSFORM "gotest_transform" FROM "Plus" IN "gotest_transform.py";`, true)
	file = filepath.ToSlash(filepath.Join(dir, "python.txt"))
	python := &rpc.TaskInfo{TaskType: rpc.TaskType_PYTHON, DataFlowType: rpc.DataFlowType_BATCH, PyTaskName: optionalString("gotest_transform")}
	id, err = session.CommitTransformTasks([]*rpc.TaskInfo{tasks[0], python}, rpc.ExportType_FILE, file, "", true)
	must(t, err)
	finish(id)
	exported(file, "12", "23")

	id, err = session.CommitTransformTasks(tasks, rpc.ExportType_LOG, "", "every 1 hour", false)
	must(t, err)
	stateOf := func(state *rpc.JobState) (ret rpc.JobState) {
		jobs, err := session.ShowEligibleJob(state)
		must(t, err)
		for state, ids := range jobs {
			for _, other := range ids {
				if other == id {
					ret = state
				}
			}
		}
		return ret
	}
	state := stateOf(nil)
	if state == rpc.JobState_JOB_UNKNOWN || state == rpc.JobState_JOB_FINISHED {
		t.Fatalf("a scheduled job is %s", state)
	}
	must(t, session.CancelTransformJob(id))
	equal(t, stateOf(rpc.JobStatePtr(rpc.JobState_JOB_CLOSED)), rpc.JobState_JOB_CLOSED)
}

func TestIntegrationCurveMatch(t *testing.T) {
	session, prefix := integrationSession(t)
	paths := []string{prefix + ".flat", prefix + ".peak"}
	types := []rpc.DataType{rpc.DataType_DOUBLE, rpc.DataType_DOUBLE}
	var keys []int64
	var rows [][]interface{}
	for i := 0; i < 60; i++ {
		peak := 0.0
		if i >= 20 && i < 30 {
			peak = 5 - math.Abs(float64(i-25))
		}
		keys = append(keys, int64(i))
		rows = append(rows, []interface{}{float64(i % 2), peak})
	}
	must(t, session.InsertRowRecords(paths, keys, rows, types, nil))
	result, err := session.CurveMatch(paths, 0, 60, []float64{0, 1, 2, 3, 4, 5, 4, 3, 2, 1}, 1)
	must(t, err)
	if result.MatchedPath != paths[1] || result.MatchedTimestamp < 15 || result.MatchedTimestamp > 25 {
		t.Fatalf("unexpected match: %v", *result)
	}
}

func TestIntegrationStorageEngine(t *testing.T) {
	session, _ := integrationSession(t)
	needSameHost(t, session)
	parent, err := os.MkdirTemp("", "gotest")
	must(t, err)
	defer os.RemoveAll(parent)
	// IGinX walks through the parent of a directory to query it, so that should not be the one of
	// all temporary files
	dir := filepath.Join(parent, "data")
	must(t, os.Mkdir(dir, 0o755))
	must(t, os.WriteFile(filepath.Join(dir, "a.txt"), []byte("data"), 0o644))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	must(t, listener.Close())

	if session.AddStorageEngine("127.0.0.1", port, "paper", nil) == nil {
		t.Fatal("expected an error for an unknown type")
	}
	find := func() *StorageEngineInfo {
		info, err := session.GetClusterInfo()
		must(t, err)
		for _, engine := range info.GetStorageEngineInfos() {
			if engine.SchemaPrefix == "gotest_engine" {
				return &engine
			}
		}
		return nil
	}
	remove := func(engine *StorageEngineInfo) error {
		return session.RemoveStorageEngine([]*rpc.RemovedStorageEngineInfo{{
			IP: engine.Ip, Port: engine.Port, SchemaPrefix: engine.SchemaPrefix, DataPrefix: engine.DataPrefix,
		}}, true)
	}
	if engine := find(); engine != nil {
		must(t, remove(engine)) // of a run that failed
	}
	must(t, session.AddStorageEngine("127.0.0.1", port, "filesystem", map[string]string{
		"iginx_port": session.GetPort(), "has_data": "true", "is_read_only": "true",
		"dummy_dir": filepath.ToSlash(dir), "schema_prefix": "gotest_engine",
	}))
	defer func() {
		if engine := find(); engine != nil { // the test failed: do not leave it without its directory
			must(t, remove(engine))
		}
	}()
	engine := find()
	if engine == nil || engine.Type != "filesystem" || strconv.Itoa(int(engine.Port)) != port {
		t.Fatalf("unexpected engine: %v", engine)
	}
	data := execute(t, session, "SELECT * FROM gotest_engine;").GetQueryDataSet()
	if len(data.Values) != 1 || data.Values[0][len(data.Paths)-1] != "data" {
		t.Fatalf("unexpected content of the file: %v %v", data.Paths, data.Values)
	}
	must(t, remove(engine))
	if engine = find(); engine != nil {
		t.Fatalf("not removed: %v", engine)
	}
}

func TestIntegrationPool(t *testing.T) {
	session, prefix := integrationSession(t)
	pool, err := NewSessionPoolWithConfig(SessionPoolConfig{
		Endpoints: []Endpoint{{Host: session.GetHost(), Port: session.GetPort()}}, MaxSize: 4,
	})
	must(t, err)
	defer pool.Close()

	paths, types := []string{prefix + ".a"}, []rpc.DataType{rpc.DataType_LONG}
	var group sync.WaitGroup
	for i := 0; i < 20; i++ {
		group.Add(1)
		go func(key int64) {
			defer group.Done()
			if err := pool.Do(func(session *Session) error {
				return session.InsertRowRecords(paths, []int64{key}, [][]interface{}{{key}}, types, nil)
			}); err != nil {
				t.Error(err)
			}
		}(int64(i))
	}
	group.Wait()

	err = pool.Do(func(session *Session) error {
		dataSet, err := session.Query(paths, 0, 100, nil)
		if err == nil && len(dataSet.Values) != 20 {
			err = fmt.Errorf("%d rows", len(dataSet.Values))
		}
		return err
	})
	must(t, err)
	if size := pool.AvailableSize(); size == 0 || size > 4 {
		t.Fatalf("%d sessions", size)
	}
}
