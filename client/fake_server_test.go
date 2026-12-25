package client

import (
	"context"
	"net"
	"reflect"
	"sync"
	"testing"

	"github.com/THUIGinX/IGinX-client-go/rpc"
	"github.com/apache/thrift/lib/go/thrift"
)

// fakeServer is an IGinX that answers the requests a test needs, and panics on others. Requests go
// through a real connection, so the tests cover the encoding of the requests as well.
type fakeServer struct {
	rpc.IService
	listener net.Listener

	mu         sync.Mutex
	conns      []net.Conn
	lastId     int64
	opened     []int64
	closed     []int64
	openStatus *rpc.Status // the answer to openSession, if not a success
	login      *rpc.OpenSessionReq

	handle func(req interface{}) (interface{}, error) // answers all requests but the ones on sessions
}

func ok() *rpc.Status {
	return &rpc.Status{Code: SuccessCode}
}

func failure(code int32, message string) *rpc.Status {
	return &rpc.Status{Code: code, Message: &message}
}

func startFakeServer(t *testing.T, firstId int64) *fakeServer {
	t.Helper()
	server := &fakeServer{lastId: firstId - 1}
	server.listen(t, "127.0.0.1:0")
	t.Cleanup(server.stop)
	return server
}

func (f *fakeServer) listen(t *testing.T, address string) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	f.listener = listener
	processor := rpc.NewIServiceProcessor(f)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.conns = append(f.conns, conn)
			f.mu.Unlock()
			go func() {
				protocol := thrift.NewTBinaryProtocolConf(thrift.NewTSocketFromConnConf(conn, nil), nil)
				for {
					if more, _ := processor.Process(context.Background(), protocol, protocol); !more {
						_ = conn.Close()
						return
					}
				}
			}()
		}
	}()
}

// dropConnections makes the open connections fail, while new ones are still accepted.
func (f *fakeServer) dropConnections() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, conn := range f.conns {
		_ = conn.Close()
	}
	f.conns = nil
}

func (f *fakeServer) stop() {
	_ = f.listener.Close()
	f.dropConnections()
}

func (f *fakeServer) address() (host, port string) {
	host, port, _ = net.SplitHostPort(f.listener.Addr().String())
	return host, port
}

func (f *fakeServer) sessions() (opened, closed []int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.opened...), append([]int64(nil), f.closed...)
}

func (f *fakeServer) setOpenStatus(status *rpc.Status) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.openStatus = status
}

func (f *fakeServer) OpenSession(_ context.Context, req *rpc.OpenSessionReq) (*rpc.OpenSessionResp, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.login = req
	if f.openStatus != nil {
		return &rpc.OpenSessionResp{Status: f.openStatus}, nil
	}
	f.lastId++
	id := f.lastId
	f.opened = append(f.opened, id)
	return &rpc.OpenSessionResp{Status: ok(), SessionId: &id}, nil
}

func (f *fakeServer) CloseSession(_ context.Context, req *rpc.CloseSessionReq) (*rpc.Status, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = append(f.closed, req.SessionId)
	return ok(), nil
}

// answer has handle answer a request, and stores the response in what resp points to.
func (f *fakeServer) answer(req, resp interface{}) error {
	answer, err := f.handle(req)
	if err == nil {
		reflect.ValueOf(resp).Elem().Set(reflect.ValueOf(answer))
	}
	return err
}

func (f *fakeServer) DeleteColumns(_ context.Context, req *rpc.DeleteColumnsReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) InsertColumnRecords(_ context.Context, req *rpc.InsertColumnRecordsReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) InsertNonAlignedColumnRecords(_ context.Context, req *rpc.InsertNonAlignedColumnRecordsReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) InsertRowRecords(_ context.Context, req *rpc.InsertRowRecordsReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) InsertNonAlignedRowRecords(_ context.Context, req *rpc.InsertNonAlignedRowRecordsReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) DeleteDataInColumns(_ context.Context, req *rpc.DeleteDataInColumnsReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) QueryData(_ context.Context, req *rpc.QueryDataReq) (resp *rpc.QueryDataResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) AddStorageEngines(_ context.Context, req *rpc.AddStorageEnginesReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) RemoveStorageEngine(_ context.Context, req *rpc.RemoveStorageEngineReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) AggregateQuery(_ context.Context, req *rpc.AggregateQueryReq) (resp *rpc.AggregateQueryResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) LastQuery(_ context.Context, req *rpc.LastQueryReq) (resp *rpc.LastQueryResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) DownsampleQuery(_ context.Context, req *rpc.DownsampleQueryReq) (resp *rpc.DownsampleQueryResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) ShowColumns(_ context.Context, req *rpc.ShowColumnsReq) (resp *rpc.ShowColumnsResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) GetReplicaNum(_ context.Context, req *rpc.GetReplicaNumReq) (resp *rpc.GetReplicaNumResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) ExecuteSql(_ context.Context, req *rpc.ExecuteSqlReq) (resp *rpc.ExecuteSqlResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) UpdateUser(_ context.Context, req *rpc.UpdateUserReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) AddUser(_ context.Context, req *rpc.AddUserReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) DeleteUser(_ context.Context, req *rpc.DeleteUserReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) GetUser(_ context.Context, req *rpc.GetUserReq) (resp *rpc.GetUserResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) GetClusterInfo(_ context.Context, req *rpc.GetClusterInfoReq) (resp *rpc.GetClusterInfoResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) ExecuteStatement(_ context.Context, req *rpc.ExecuteStatementReq) (resp *rpc.ExecuteStatementResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) FetchResults(_ context.Context, req *rpc.FetchResultsReq) (resp *rpc.FetchResultsResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) LoadCSV(_ context.Context, req *rpc.LoadCSVReq) (resp *rpc.LoadCSVResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) LoadUDF(_ context.Context, req *rpc.LoadUDFReq) (resp *rpc.LoadUDFResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) CloseStatement(_ context.Context, req *rpc.CloseStatementReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) CommitTransformJob(_ context.Context, req *rpc.CommitTransformJobReq) (resp *rpc.CommitTransformJobResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) QueryTransformJobStatus(_ context.Context, req *rpc.QueryTransformJobStatusReq) (resp *rpc.QueryTransformJobStatusResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) ShowEligibleJob(_ context.Context, req *rpc.ShowEligibleJobReq) (resp *rpc.ShowEligibleJobResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) CancelTransformJob(_ context.Context, req *rpc.CancelTransformJobReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) CurveMatch(_ context.Context, req *rpc.CurveMatchReq) (resp *rpc.CurveMatchResp, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func (f *fakeServer) UploadFileChunk(_ context.Context, req *rpc.UploadFileReq) (resp *rpc.Status, err error) {
	err = f.answer(req, &resp)
	return resp, err
}

func openSession(t *testing.T, server *fakeServer) *Session {
	t.Helper()
	host, port := server.address()
	session := NewSessionWithDefaultUser(host, port)
	if err := session.Open(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}
