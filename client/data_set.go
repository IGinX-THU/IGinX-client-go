package client

import (
	"fmt"
	"strings"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

type QueryDataSet struct {
	Paths      []string
	TagsList   []map[string]string // the tags of each path
	Types      []rpc.DataType
	Timestamps []int64
	Values     [][]interface{}
}

func NewQueryDataSet(paths []string, types []rpc.DataType, timeBuffer []byte, valuesList, bitmapList [][]byte) *QueryDataSet {
	var values [][]interface{}
	for i := range valuesList {
		var rowValues []interface{}
		valuesBuffer := valuesList[i]
		bitmapBuffer := bitmapList[i]

		bitmap := NewBitmapWithBuf(len(types), bitmapBuffer)
		for j := range types {
			if notNil, _ := bitmap.Get(j); notNil {
				var value interface{}
				value, valuesBuffer = GetValueFromBytes(valuesBuffer, types[j])
				rowValues = append(rowValues, value)
			} else {
				rowValues = append(rowValues, nil)
			}
		}
		values = append(values, rowValues)
	}

	return &QueryDataSet{
		Paths:      paths,
		Types:      types,
		Timestamps: GetLongArrayFromBytes(timeBuffer),
		Values:     values,
	}
}

func newQueryDataSet(paths []string, tagsList []map[string]string, types []rpc.DataType, data *rpc.QueryDataSet) *QueryDataSet {
	if data == nil {
		data = &rpc.QueryDataSet{}
	}
	dataSet := NewQueryDataSet(paths, types, data.GetKeys(), data.GetValuesList(), data.GetBitmapList())
	dataSet.TagsList = tagsList
	return dataSet
}

func (s *QueryDataSet) PrintDataSet() {
	fmt.Println("Start print data set")
	fmt.Println("-------------------------------------")
	if len(s.Timestamps) != 0 {
		fmt.Print("Time ")
	}
	for i := range s.Paths {
		fmt.Print(s.Paths[i], " ")
	}
	fmt.Println()
	for i := range s.Values {
		if len(s.Timestamps) != 0 && i < len(s.Timestamps) {
			fmt.Print(s.Timestamps[i], " ")
		}
		for j := range s.Values[i] {
			fmt.Print(s.Values[i][j], " ")
		}
		fmt.Println()
	}
	fmt.Println("-------------------------------------")
	fmt.Println()
}

type AggregateQueryDataSet struct {
	Paths         []string
	AggregateType rpc.AggregateType
	Timestamps    []int64
	Values        []interface{}
}

func NewAggregateQueryDataSet(paths []string, timeBuffer, valuesBuffer []byte, types []rpc.DataType, aggregateType rpc.AggregateType) *AggregateQueryDataSet {
	dataSet := AggregateQueryDataSet{
		Paths:         paths,
		AggregateType: aggregateType,
		Values:        GetValueByDataTypeList(valuesBuffer, types),
	}

	if timeBuffer != nil {
		dataSet.Timestamps = GetLongArrayFromBytes(timeBuffer)
	}

	return &dataSet
}

func (s *AggregateQueryDataSet) PrintDataSet() {
	fmt.Println("Start print aggregate data set")
	fmt.Println("-------------------------------------")

	for _, path := range s.Paths {
		fmt.Print(s.AggregateType.String()+"("+path+")", " ")
	}
	fmt.Println()
	for _, value := range s.Values {
		fmt.Print(value, " ")
	}
	fmt.Println()

	fmt.Println("-------------------------------------")
	fmt.Println()
}

type StateType int32

const (
	HasMore StateType = 0
	NoMore  StateType = 1
	Unknown StateType = 2
)

// StreamDataSet is read row by row with HasMore and NextRow. As the rows are fetched on the way,
// Err has to be checked once there are no more of them.
type StreamDataSet struct {
	session    *Session
	fetchSize  int32
	queryId    int64
	columns    []string
	types      []rpc.DataType
	valuesList [][]byte
	bitmapList [][]byte
	index      int
	state      StateType
	err        error

	warningMsg      string
	exportStreamDir string
	exportCSV       *rpc.ExportCSV
	columnRoles     []rpc.ColumnRole
}

func NewStreamDataSet(session *Session, fetchSize int32, queryId int64, columns []string, types []rpc.DataType, valuesList, bitmapList [][]byte) *StreamDataSet {
	return &StreamDataSet{
		session:    session,
		fetchSize:  fetchSize,
		queryId:    queryId,
		columns:    columns,
		types:      types,
		valuesList: valuesList,
		bitmapList: bitmapList,
		index:      0,
		state:      Unknown,
	}
}

func (s *StreamDataSet) Close() error {
	return s.session.closeQuery(s.queryId)
}

func (s *StreamDataSet) fetch() {
	s.bitmapList = nil
	s.valuesList = nil
	s.index = 0

	dataSet, hasMore, err := s.session.fetchResult(s.queryId, s.fetchSize)
	if err != nil {
		s.err = fmt.Errorf("fail to fetch stream data: %w", err)
		return
	}
	if dataSet != nil {
		s.bitmapList = dataSet.GetBitmapList()
		s.valuesList = dataSet.GetValuesList()
	}
	if hasMore {
		s.state = HasMore
	} else {
		s.state = NoMore
	}
}

// HasMore tells whether NextRow will return a row. If not, Err tells whether that is because all
// rows were read, or because fetching them failed.
func (s *StreamDataSet) HasMore() bool {
	for s.index >= len(s.valuesList) {
		if s.state == NoMore || s.err != nil {
			return false
		}
		s.fetch()
	}
	return true
}

// Err returns the error that made HasMore return false before all rows were read, if any.
func (s *StreamDataSet) Err() error {
	return s.err
}

// GetColumnList returns the names of the columns, in the order of the statement. Both the row key
// and an ordinary column may be named key, see GetColumnRoles.
func (s *StreamDataSet) GetColumnList() []string {
	return s.columns
}

// GetColumnRoles tells for each column whether it is the row key or an ordinary column.
func (s *StreamDataSet) GetColumnRoles() []rpc.ColumnRole {
	return s.columnRoles
}

func (s *StreamDataSet) GetDataTypeList() []rpc.DataType {
	return s.types
}

func (s *StreamDataSet) GetWarningMsg() string {
	return s.warningMsg
}

// GetExportStreamDir returns the directory of a query that ends with INTO OUTFILE ... AS STREAM.
func (s *StreamDataSet) GetExportStreamDir() string {
	return s.exportStreamDir
}

// GetExportCSV returns the options of a query that ends with INTO OUTFILE ... AS CSV, or nil. It
// is up to the caller to write the rows to the file.
func (s *StreamDataSet) GetExportCSV() *rpc.ExportCSV {
	return s.exportCSV
}

// GetCSVHeader returns the names of the columns as LOAD DATA reads them from a CSV file. There, the
// first column named key, in any case, is the row key. Backquotes mark an ordinary column.
func (s *StreamDataSet) GetCSVHeader() []string {
	header := make([]string, len(s.columns))
	for i, name := range s.columns {
		isRowKey := i < len(s.columnRoles) && s.columnRoles[i] == rpc.ColumnRole_ROW_KEY
		if !isRowKey && strings.EqualFold(name, "key") {
			name = "`" + name + "`"
		}
		header[i] = name
	}
	return header
}

// GetActualSize returns the number of rows in the batch that was fetched last.
func (s *StreamDataSet) GetActualSize() int {
	return len(s.valuesList)
}

func (s *StreamDataSet) NextRow() []interface{} {
	if !s.HasMore() {
		return nil
	}
	rowValues := make([]interface{}, 0, len(s.types))
	s.readRow(func(value interface{}) {
		rowValues = append(rowValues, value)
	})
	return rowValues
}

// NextRowAsBytes returns the next row like NextRow, but encoded as IGinX exports it to a stream:
// numbers are little-endian, and nulls are empty.
func (s *StreamDataSet) NextRowAsBytes() [][]byte {
	if !s.HasMore() {
		return nil
	}
	rowValues := make([][]byte, 0, len(s.types))
	s.readRow(func(value interface{}) {
		rowValues = append(rowValues, valueToExportBytes(value))
	})
	return rowValues
}

// readRow passes on the values of the current row, which HasMore made sure is there.
func (s *StreamDataSet) readRow(add func(value interface{})) {
	bitmapBuffer := s.bitmapList[s.index]
	valuesBuffer := s.valuesList[s.index]
	s.index++

	bitmap := NewBitmapWithBuf(len(s.types), bitmapBuffer)
	for i, dataType := range s.types {
		var value interface{}
		if notNil, _ := bitmap.Get(i); notNil {
			value, valuesBuffer = GetValueFromBytes(valuesBuffer, dataType)
		}
		add(value)
	}
}

func (s *StreamDataSet) PrintDataSet() {
	fmt.Println("Start print stream data set")
	fmt.Println("-------------------------------------")

	for _, column := range s.columns {
		fmt.Print(column, " ")
	}
	fmt.Println()
	for s.HasMore() {
		values := s.NextRow()
		for _, value := range values {
			fmt.Print(value, " ")
		}
		fmt.Println()
	}
	if s.err != nil {
		fmt.Println(s.err)
	}

	fmt.Println("-------------------------------------")
	fmt.Println()
}

type SQLDataSet struct {
	Type          rpc.SqlType
	ParseErrorMsg string

	QueryDataSet *QueryDataSet

	TimeSeries  []*TimeSeries
	ReplicaNum  int32
	PointsNum   int64
	ClusterInfo *ClusterInfo

	RegisterTasks []*rpc.RegisterTaskInfo
	JobId         int64
	JobState      rpc.JobState
	JobStateMap   map[rpc.JobState][]int64
	JobYamlPath   string
	Configs       map[string]string
	LoadCsvPath   string
	UDFModulePath string
	SessionIDs    []int64
	Rules         map[string]bool
	Users         []User
}

func NewSQLDataSet(resp *rpc.ExecuteSqlResp) *SQLDataSet {
	dataSet := &SQLDataSet{
		Type:          resp.GetType(),
		ParseErrorMsg: resp.GetParseErrorMsg(),
	}

	switch dataSet.Type {
	case rpc.SqlType_GetReplicaNum:
		dataSet.ReplicaNum = resp.GetReplicaNum()
		break
	case rpc.SqlType_CountPoints:
		dataSet.PointsNum = resp.GetPointsNum()
		break
	case rpc.SqlType_ShowColumns:
		var timeSeries []*TimeSeries
		for i := 0; i < len(resp.GetPaths()); i++ {
			ts := NewTimeSeries(resp.GetPaths()[i], resp.GetDataTypeList()[i])
			timeSeries = append(timeSeries, &ts)
		}
		dataSet.TimeSeries = timeSeries
		break
	case rpc.SqlType_ShowClusterInfo:
		dataSet.ClusterInfo = NewClusterInfo(
			resp.GetIginxInfos(),
			resp.GetStorageEngineInfos(),
			resp.GetMetaStorageInfos(),
			resp.GetLocalMetaStorageInfo(),
		)
		break
	case rpc.SqlType_Query:
		dataSet.QueryDataSet = newQueryDataSet(
			resp.GetPaths(),
			resp.GetTagsList(),
			resp.GetDataTypeList(),
			resp.GetQueryDataSet(),
		)
	case rpc.SqlType_ShowRegisterTask:
		dataSet.RegisterTasks = resp.GetRegisterTaskInfos()
	case rpc.SqlType_CommitTransformJob:
		dataSet.JobId = resp.GetJobId()
		dataSet.JobYamlPath = resp.GetJobYamlPath()
	case rpc.SqlType_ShowJobStatus:
		dataSet.JobState = resp.GetJobState()
	case rpc.SqlType_ShowEligibleJob:
		dataSet.JobStateMap = resp.GetJobStateMap()
	case rpc.SqlType_ShowConfig:
		dataSet.Configs = resp.GetConfigs()
	case rpc.SqlType_LoadCsv:
		dataSet.LoadCsvPath = resp.GetLoadCsvPath()
	case rpc.SqlType_RegisterTask:
		dataSet.UDFModulePath = resp.GetUDFModulePath()
	case rpc.SqlType_ShowSessionID:
		dataSet.SessionIDs = resp.GetSessionIDList()
	case rpc.SqlType_ShowRules:
		dataSet.Rules = resp.GetRules()
	case rpc.SqlType_ShowUser:
		dataSet.Users = newUsers(resp.GetUsernames(), resp.GetUserTypes(), resp.GetAuths())
	}

	return dataSet
}

func (s *SQLDataSet) GetParseErrorMsg() string {
	return s.ParseErrorMsg
}

func (s *SQLDataSet) IsQuery() bool {
	return s.Type == rpc.SqlType_Query
}

func (s *SQLDataSet) GetReplicaNum() int32 {
	return s.ReplicaNum
}

func (s *SQLDataSet) GetPointsNum() int64 {
	return s.PointsNum
}

func (s *SQLDataSet) GetTimeSeries() []*TimeSeries {
	return s.TimeSeries
}

func (s *SQLDataSet) GetClusterInfo() *ClusterInfo {
	return s.ClusterInfo
}

func (s *SQLDataSet) GetQueryDataSet() *QueryDataSet {
	return s.QueryDataSet
}

// GetRegisterTasks returns the result of SHOW FUNCTIONS.
func (s *SQLDataSet) GetRegisterTasks() []*rpc.RegisterTaskInfo {
	return s.RegisterTasks
}

func (s *SQLDataSet) GetJobId() int64 {
	return s.JobId
}

// GetJobState returns the result of SHOW TRANSFORM JOB STATUS.
func (s *SQLDataSet) GetJobState() rpc.JobState {
	return s.JobState
}

// GetJobStateMap returns the result of SHOW TRANSFORM JOBS.
func (s *SQLDataSet) GetJobStateMap() map[rpc.JobState][]int64 {
	return s.JobStateMap
}

// GetJobYamlPath returns the path in a COMMIT TRANSFORM JOB statement. ExecuteSQL does not commit
// the job, Session.CommitTransformJob does.
func (s *SQLDataSet) GetJobYamlPath() string {
	return s.JobYamlPath
}

// GetConfigs returns the result of SHOW CONFIG.
func (s *SQLDataSet) GetConfigs() map[string]string {
	return s.Configs
}

// GetLoadCsvPath returns the path in a LOAD DATA statement. ExecuteSQL does not load the file, see
// Session.ExecuteLoadCSV.
func (s *SQLDataSet) GetLoadCsvPath() string {
	return s.LoadCsvPath
}

// GetUDFModulePath returns the path in a CREATE FUNCTION statement. ExecuteSQL does not always
// create the function, Session.ExecuteRegisterTask does.
func (s *SQLDataSet) GetUDFModulePath() string {
	return s.UDFModulePath
}

// GetSessionIDs returns the result of SHOW SESSIONID.
func (s *SQLDataSet) GetSessionIDs() []int64 {
	return s.SessionIDs
}

// GetRules returns the result of SHOW RULES.
func (s *SQLDataSet) GetRules() map[string]bool {
	return s.Rules
}

// GetUsers returns the result of SHOW USER.
func (s *SQLDataSet) GetUsers() []User {
	return s.Users
}

type CurveMatchResult struct {
	MatchedTimestamp int64
	MatchedPath      string
}
