package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/THUIGinX/IGinX-client-go/rpc"
	"github.com/apache/thrift/lib/go/thrift"
)

const (
	DefaultUsername = "root"
	DefaultPassword = "root"

	maxRedirects = 3
)

// Session is a connection to IGinX. It can be shared by goroutines, but runs one request at a
// time: use a SessionPool to run requests in parallel.
type Session struct {
	// mu guards all the fields below, and the connection, which cannot be used concurrently.
	mu sync.Mutex

	host     string
	port     string
	username string
	password string

	isClose   bool
	broken    bool // the connection failed, only Close is of use now
	client    *rpc.IServiceClient
	sessionId int64
	transport thrift.TTransport
}

func NewSession(host, port, username, password string) *Session {
	return &Session{
		host:     host,
		port:     port,
		username: username,
		password: password,
		isClose:  true,
	}
}

func NewSessionWithDefaultUser(host, port string) *Session {
	return NewSession(host, port, DefaultUsername, DefaultPassword)
}

func (s *Session) Open() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.isClose {
		return nil
	}
	return s.connect()
}

func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClose {
		return nil
	}

	defer s.disconnect()
	if s.broken {
		return nil
	}
	return s.logout()
}

// IsClosed tells whether the session has to be opened before it can be used.
func (s *Session) IsClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isClose
}

// GetSessionId returns the id IGinX gave to the session when it was opened.
func (s *Session) GetSessionId() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionId
}

// GetHost returns the host the session is connected to, which changes if IGinX redirects it.
func (s *Session) GetHost() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.host
}

// GetPort returns the port the session is connected to, which changes if IGinX redirects it.
func (s *Session) GetPort() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.port
}

func (s *Session) GetUsername() string {
	return s.username
}

func (s *Session) GetPassword() string {
	return s.password
}

// connect opens a connection and logs in, at the address IGinX redirects to if it does.
func (s *Session) connect() error {
	for redirects := 0; ; redirects++ {
		status, err := s.login()
		if err != nil {
			s.disconnect()
			return err
		}
		if status.GetCode() != RedirectCode {
			if err = verifyStatus(status); err != nil {
				s.disconnect()
				return err
			}
			s.isClose = false
			s.broken = false
			return nil
		}

		s.disconnect()
		if redirects == maxRedirects {
			return errors.New("too many redirects")
		}
		if err = s.setAddress(status.GetMessage()); err != nil {
			return err
		}
	}
}

func (s *Session) login() (*rpc.Status, error) {
	transport, err := thrift.NewTSocket(net.JoinHostPort(s.host, s.port))
	if err != nil {
		return nil, err
	}
	if err = transport.Open(); err != nil {
		return nil, err
	}
	s.transport = transport

	protocolFactory := thrift.NewTBinaryProtocolFactoryDefault()
	iprot := protocolFactory.GetProtocol(transport)
	oprot := protocolFactory.GetProtocol(transport)
	s.client = rpc.NewIServiceClient(thrift.NewTStandardClient(iprot, oprot))

	version := int32(rpc.PROTOCOL_VERSION)
	resp, err := s.client.OpenSession(context.Background(), &rpc.OpenSessionReq{
		Username:        &s.username,
		Password:        &s.password,
		ProtocolVersion: &version,
	})
	if err != nil {
		return nil, err
	}
	s.sessionId = resp.GetSessionId()
	return resp.GetStatus(), nil
}

func (s *Session) logout() error {
	status, err := s.client.CloseSession(context.Background(), &rpc.CloseSessionReq{SessionId: s.sessionId})
	if err != nil {
		return err
	}
	return verifyStatus(status)
}

func (s *Session) disconnect() {
	s.isClose = true
	if s.transport != nil {
		_ = s.transport.Close()
		s.transport = nil
	}
}

func (s *Session) setAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("unexpected redirect address %q: %w", address, err)
	}
	s.host, s.port = host, port
	return nil
}

// execute runs a request, again on the IGinX it is redirected to if it is. The request has to use
// the session id it is given, as a redirect changes it.
func (s *Session) execute(request func(ctx context.Context, sessionId int64) (*rpc.Status, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.isClose {
		return ErrSessionClosed
	}
	for redirects := 0; ; redirects++ {
		status, err := request(context.Background(), s.sessionId)
		if err != nil {
			// an application exception is an answer of the server, anything else may have left
			// a part of a message behind in the connection
			var answer thrift.TApplicationException
			s.broken = !errors.As(err, &answer)
			return err
		}
		if status.GetCode() != RedirectCode {
			return verifyStatus(status)
		}

		if redirects == maxRedirects {
			return errors.New("too many redirects")
		}
		_ = s.logout()
		s.disconnect()
		if err = s.setAddress(status.GetMessage()); err != nil {
			return err
		}
		if err = s.connect(); err != nil {
			return err
		}
	}
}

// isUsable tells whether another request may succeed on the session.
func (s *Session) isUsable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.isClose && !s.broken
}

// isBroken tells whether the connection of the session failed, rather than being closed.
func (s *Session) isBroken() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.broken
}

// abandon closes the connection without telling IGinX, which may not be there anymore.
func (s *Session) abandon() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disconnect()
}

// statusOf adapts the result of a request to what execute expects.
func statusOf(resp interface{ GetStatus() *rpc.Status }, err error) (*rpc.Status, error) {
	if err != nil {
		return nil, err
	}
	return resp.GetStatus(), nil
}

// AddStorageEngine adds a storage engine, whose type is one of the names of rpc.StorageEngineType.
func (s *Session) AddStorageEngine(ip, port, engineType string, extra map[string]string) error {
	portInt32, err := strconv.ParseInt(port, 10, 32)
	if err != nil {
		return err
	}
	storageEngineType, err := rpc.StorageEngineTypeFromString(engineType)
	if err != nil {
		return fmt.Errorf("unknown storage engine type %q", engineType)
	}

	return s.BatchAddStorageEngine([]*rpc.StorageEngine{{
		IP:          ip,
		Port:        int32(portInt32),
		Type:        storageEngineType,
		ExtraParams: extra,
	}})
}

func (s *Session) BatchAddStorageEngine(engines []*rpc.StorageEngine) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.AddStorageEngines(ctx, &rpc.AddStorageEnginesReq{
			SessionId:      sessionId,
			StorageEngines: engines,
		})
	})
}

// RemoveStorageEngine removes storage engines from the IGinX the session is connected to, or from
// all of the cluster.
func (s *Session) RemoveStorageEngine(engines []*rpc.RemovedStorageEngineInfo, forAllIginx bool) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.RemoveStorageEngine(ctx, &rpc.RemoveStorageEngineReq{
			SessionId:                    sessionId,
			RemovedStorageEngineInfoList: engines,
			ForAllIginx:                  forAllIginx,
		})
	})
}

func (s *Session) GetReplicaNum() (int32, error) {
	var resp *rpc.GetReplicaNumResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.GetReplicaNum(ctx, &rpc.GetReplicaNumReq{SessionId: sessionId})
		return statusOf(resp, err)
	})
	if err != nil {
		return 0, err
	}
	return resp.GetReplicaNum(), nil
}

func (s *Session) GetClusterInfo() (*ClusterInfo, error) {
	var resp *rpc.GetClusterInfoResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.GetClusterInfo(ctx, &rpc.GetClusterInfoReq{SessionId: sessionId})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return NewClusterInfoWithResp(resp), nil
}

func (s *Session) AddUser(username, password string, auths []rpc.AuthType) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.AddUser(ctx, &rpc.AddUserReq{
			SessionId: sessionId,
			Username:  username,
			Password:  password,
			Auths:     auths,
		})
	})
}

func (s *Session) DeleteUser(username string) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.DeleteUser(ctx, &rpc.DeleteUserReq{SessionId: sessionId, Username: username})
	})
}

// UpdateUser changes the password and the permissions of a user. An empty password or nil auths
// leave the current ones as they are.
func (s *Session) UpdateUser(username, password string, auths []rpc.AuthType) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.UpdateUser(ctx, &rpc.UpdateUserReq{
			SessionId: sessionId,
			Username:  username,
			Password:  optionalString(password),
			Auths:     auths,
		})
	})
}

// GetUsers returns the users with the given names, or all users if no name is given.
func (s *Session) GetUsers(usernames ...string) ([]User, error) {
	var resp *rpc.GetUserResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.GetUser(ctx, &rpc.GetUserReq{SessionId: sessionId, Usernames: usernames})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return newUsers(resp.GetUsernames(), resp.GetUserTypes(), resp.GetAuths()), nil
}

func (s *Session) ListTimeSeries() ([]TimeSeries, error) {
	var resp *rpc.ShowColumnsResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.ShowColumns(ctx, &rpc.ShowColumnsReq{SessionId: sessionId})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}

	var ret []TimeSeries
	for i := 0; i < len(resp.GetPaths()); i++ {
		ts := NewTimeSeries(resp.GetPaths()[i], resp.GetDataTypeList()[i])
		ret = append(ret, ts)
	}
	return ret, nil
}

func (s *Session) DeleteTimeSeries(path string, options ...DeleteOption) error {
	return s.BatchDeleteTimeSeries([]string{path}, options...)
}

func (s *Session) BatchDeleteTimeSeries(paths []string, options ...DeleteOption) error {
	opts := newDeleteOptions(nil, options)
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.DeleteColumns(ctx, &rpc.DeleteColumnsReq{
			SessionId:  sessionId,
			Paths:      paths,
			TagsList:   opts.tagsList,
			FilterType: opts.filterType,
		})
	})
}

func (s *Session) DeleteData(path string, startTime, endTime int64, tagsList map[string][]string, options ...DeleteOption) error {
	return s.BatchDeleteData([]string{path}, startTime, endTime, tagsList, options...)
}

func (s *Session) BatchDeleteData(paths []string, startTime, endTime int64, tagsList map[string][]string, options ...DeleteOption) error {
	opts := newDeleteOptions(tagsList, options)
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.DeleteDataInColumns(ctx, &rpc.DeleteDataInColumnsReq{
			SessionId:  sessionId,
			Paths:      paths,
			StartKey:   startTime,
			EndKey:     endTime,
			TagsList:   opts.tagsList,
			FilterType: opts.filterType,
		})
	})
}

func (s *Session) Query(paths []string, startTime, endTime int64, tagList map[string][]string, options ...QueryOption) (*QueryDataSet, error) {
	opts := newQueryOptions(tagList, options)
	var resp *rpc.QueryDataResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.QueryData(ctx, &rpc.QueryDataReq{
			SessionId:     sessionId,
			Paths:         mergeAndSortPaths(paths),
			StartKey:      startTime,
			EndKey:        endTime,
			TagsList:      opts.tagsList,
			TimePrecision: opts.precision,
			FilterType:    opts.filterType,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return newQueryDataSet(resp.GetPaths(), resp.GetTagsList(), resp.GetDataTypeList(), resp.GetQueryDataSet()), nil
}

func (s *Session) DownSampleQuery(paths []string, startTime, endTime int64, aggregateType rpc.AggregateType, precision int64, tagList map[string][]string, options ...QueryOption) (*QueryDataSet, error) {
	opts := newQueryOptions(tagList, options)
	var resp *rpc.DownsampleQueryResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.DownsampleQuery(ctx, &rpc.DownsampleQueryReq{
			SessionId:     sessionId,
			Paths:         mergeAndSortPaths(paths),
			StartKey:      startTime,
			EndKey:        endTime,
			AggregateType: aggregateType,
			Precision:     precision,
			TagsList:      opts.tagsList,
			TimePrecision: opts.precision,
			FilterType:    opts.filterType,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return newQueryDataSet(resp.GetPaths(), resp.GetTagsList(), resp.GetDataTypeList(), resp.GetQueryDataSet()), nil
}

func (s *Session) AggregateQuery(paths []string, startTime, endTime int64, aggregateType rpc.AggregateType, tagList map[string][]string, options ...QueryOption) (*AggregateQueryDataSet, error) {
	opts := newQueryOptions(tagList, options)
	var resp *rpc.AggregateQueryResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.AggregateQuery(ctx, &rpc.AggregateQueryReq{
			SessionId:     sessionId,
			Paths:         mergeAndSortPaths(paths),
			StartKey:      startTime,
			EndKey:        endTime,
			AggregateType: aggregateType,
			TagsList:      opts.tagsList,
			TimePrecision: opts.precision,
			FilterType:    opts.filterType,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}

	types := resp.GetDataTypeList()
	if len(resp.GetValuesList()) == 0 {
		types = nil // nothing matched: there are types, but no values
	}
	return NewAggregateQueryDataSet(resp.GetPaths(), resp.GetKeys(), resp.GetValuesList(), types, aggregateType), nil
}

func (s *Session) LastQuery(paths []string, startTime int64, tagList map[string][]string, options ...QueryOption) (*QueryDataSet, error) {
	opts := newQueryOptions(tagList, options)
	var resp *rpc.LastQueryResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.LastQuery(ctx, &rpc.LastQueryReq{
			SessionId:     sessionId,
			Paths:         mergeAndSortPaths(paths),
			StartKey:      startTime,
			TagsList:      opts.tagsList,
			TimePrecision: opts.precision,
			FilterType:    opts.filterType,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return newQueryDataSet(resp.GetPaths(), resp.GetTagsList(), resp.GetDataTypeList(), resp.GetQueryDataSet()), nil
}

// CurveMatch finds the part of the given columns whose shape is the most similar to curveQuery, a
// curve that has one point every curveUnit.
func (s *Session) CurveMatch(paths []string, startTime, endTime int64, curveQuery []float64, curveUnit int64) (*CurveMatchResult, error) {
	var resp *rpc.CurveMatchResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.CurveMatch(ctx, &rpc.CurveMatchReq{
			SessionId:  sessionId,
			Paths:      paths,
			StartKey:   startTime,
			EndKey:     endTime,
			CurveQuery: curveQuery,
			CurveUnit:  curveUnit,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return &CurveMatchResult{
		MatchedTimestamp: resp.GetMatchedKey(),
		MatchedPath:      resp.GetMatchedPath(),
	}, nil
}

func (s *Session) ExecuteSQL(sql string) (*SQLDataSet, error) {
	resp, err := s.executeSQL(sql, nil)
	if err != nil {
		return nil, err
	}
	return NewSQLDataSet(resp), nil
}

func (s *Session) executeSQL(sql string, isRemote *bool) (*rpc.ExecuteSqlResp, error) {
	var resp *rpc.ExecuteSqlResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.ExecuteSql(ctx, &rpc.ExecuteSqlReq{
			SessionId:     sessionId,
			Statement:     sql,
			RemoteSession: isRemote,
		})
		return statusOf(resp, err)
	})
	return resp, err
}

func (s *Session) ExecuteQuery(statement string) (*StreamDataSet, error) {
	return s.ExecuteQueryWithFetchSize(statement, math.MaxInt32)
}

func (s *Session) ExecuteQueryWithFetchSize(statement string, fetchSize int32) (*StreamDataSet, error) {
	var resp *rpc.ExecuteStatementResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.ExecuteStatement(ctx, &rpc.ExecuteStatementReq{
			SessionId: sessionId,
			Statement: statement,
			FetchSize: &fetchSize,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}

	// a statement that returns no rows, such as an INSERT, has no data set
	rows := resp.GetQueryDataSet()
	if rows == nil {
		rows = &rpc.QueryDataSetV2{}
	}
	ret := NewStreamDataSet(
		s,
		fetchSize,
		resp.GetQueryId(),
		resp.GetColumns(),
		resp.GetDataTypeList(),
		rows.GetValuesList(),
		rows.GetBitmapList(),
	)
	ret.warningMsg = resp.GetWarningMsg()
	ret.exportStreamDir = resp.GetExportStreamDir()
	ret.exportCSV = resp.GetExportCSV()
	ret.columnRoles = resp.GetColumnRoles()
	return ret, nil
}

func (s *Session) fetchResult(queryId int64, fetchSize int32) (*rpc.QueryDataSetV2, bool, error) {
	var resp *rpc.FetchResultsResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.FetchResults(ctx, &rpc.FetchResultsReq{
			SessionId: sessionId,
			QueryId:   queryId,
			FetchSize: &fetchSize,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, false, err
	}
	return resp.GetQueryDataSet(), resp.GetHasMoreResults(), nil
}

func (s *Session) closeQuery(queryId int64) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.CloseStatement(ctx, &rpc.CloseStatementReq{SessionId: sessionId, QueryId: queryId})
	})
}

func mergeAndSortPaths(paths []string) []string {
	for _, path := range paths {
		if path == "*" {
			return []string{"*"}
		}
	}

	var prefixes []string
	for _, path := range paths {
		index := strings.Index(path, "*")
		if index != -1 {
			prefixes = append(prefixes, path[0:index])
		}
	}

	var mergedPaths []string
	for _, path := range paths {
		if !strings.Contains(path, "*") {
			skip := false
			for _, prefix := range prefixes {
				if strings.HasPrefix(path, prefix) {
					skip = true
					break
				}
			}
			if skip {
				continue
			}
		}
		mergedPaths = append(mergedPaths, path)
	}

	sort.Strings(mergedPaths)
	return mergedPaths
}

// optionalString leaves a field of a request unset if there is no value for it.
func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
