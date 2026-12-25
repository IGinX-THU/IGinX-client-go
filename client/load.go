package client

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

// UploadFileChunk writes a part of a file that a later request, such as ExecuteLoadCSV, refers to
// by its name. The name must not contain a directory.
func (s *Session) UploadFileChunk(chunk *rpc.FileChunk) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.UploadFileChunk(ctx, &rpc.UploadFileReq{SessionId: sessionId, FileChunk: chunk})
	})
}

// ExecuteLoadCSV runs a LOAD DATA statement on a file that was uploaded with UploadFileChunk, and
// returns the columns and the number of records it wrote.
func (s *Session) ExecuteLoadCSV(statement, fileName string) (columns []string, recordsNum int64, err error) {
	var resp *rpc.LoadCSVResp
	err = s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.LoadCSV(ctx, &rpc.LoadCSVReq{
			SessionId:   sessionId,
			Statement:   statement,
			CsvFileName: fileName,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, 0, err
	}
	if resp.GetParseErrorMsg() != "" {
		return nil, 0, errors.New(resp.GetParseErrorMsg())
	}
	return resp.GetColumns(), resp.GetRecordsNum(), nil
}

// ExecuteRegisterTask runs a CREATE FUNCTION statement. The Python file or module it names is sent
// to IGinX if that runs on another host.
func (s *Session) ExecuteRegisterTask(statement string) error {
	return s.ExecuteRegisterTaskWithRemote(statement, !isLocalHost(s.GetHost()))
}

// ExecuteRegisterTaskWithRemote runs a CREATE FUNCTION statement. If isRemote is set, the Python
// file or module it names is read by the client and sent to IGinX, otherwise IGinX reads it.
func (s *Session) ExecuteRegisterTaskWithRemote(statement string, isRemote bool) error {
	// this finds the path in the statement, and is all that is needed for a local, absolute one
	resp, err := s.executeSQL(statement, &isRemote)
	if err != nil {
		return err
	}
	if resp.GetParseErrorMsg() != "" {
		return errors.New(resp.GetParseErrorMsg())
	}
	path := resp.GetUDFModulePath()
	if path == "" {
		return errors.New("not a statement that creates a function: " + statement)
	}
	if filepath.IsAbs(path) {
		if !isRemote {
			return nil
		}
	} else {
		absolutePath, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		// the path is the last part of the statement, but may also be a part of a name before it
		index := strings.LastIndex(statement, path)
		if index == -1 {
			return fmt.Errorf("cannot find the path %q in the statement", path)
		}
		statement = statement[:index] + filepath.ToSlash(absolutePath) + statement[index+len(path):]
		path = absolutePath
	}

	if _, err = os.Stat(path); err != nil {
		return err
	}
	module := []byte{}
	if isRemote {
		if module, err = zipModule(path); err != nil {
			return fmt.Errorf("failed to compress %s: %w", path, err)
		}
	}

	var loadResp *rpc.LoadUDFResp
	err = s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		loadResp, err = s.client.LoadUDF(ctx, &rpc.LoadUDFReq{
			SessionId: sessionId,
			Statement: statement,
			UdfFile:   module,
			IsRemote:  isRemote,
		})
		return statusOf(loadResp, err)
	})
	if err != nil {
		return err
	}
	if loadResp.GetParseErrorMsg() != "" {
		return errors.New(loadResp.GetParseErrorMsg())
	}
	return nil
}

// zipModule compresses a file, or a directory and all it contains, under its own name.
func zipModule(path string) ([]byte, error) {
	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	parent := filepath.Dir(path)

	err := filepath.Walk(path, func(file string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		name, err := filepath.Rel(parent, file)
		if err != nil {
			return err
		}
		name = filepath.ToSlash(name)
		if info.IsDir() {
			_, err = writer.Create(name + "/")
			return err
		}

		entry, err := writer.Create(name)
		if err != nil {
			return err
		}
		content, err := os.Open(file)
		if err != nil {
			return err
		}
		defer content.Close()
		_, err = io.Copy(entry, content)
		return err
	})
	if err != nil {
		return nil, err
	}
	if err = writer.Close(); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func isLocalHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	if ip.IsLoopback() {
		return true
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, addr := range addrs {
		if ipNet, ok := addr.(*net.IPNet); ok && ipNet.IP.Equal(ip) {
			return true
		}
	}
	return false
}
