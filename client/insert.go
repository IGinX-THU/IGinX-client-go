package client

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/THUIGinX/IGinX-client-go/rpc"
)

// records is the encoded form of the data of an insert request.
type records struct {
	paths      []string
	keys       []byte
	valuesList [][]byte
	bitmapList [][]byte
	types      []rpc.DataType
	tagsList   []map[string]string
}

func (s *Session) InsertRowRecords(paths []string, timestamps []int64, valueList [][]interface{}, dataTypeList []rpc.DataType, tagsList []map[string]string, options ...InsertOption) error {
	data, err := encodeRows(paths, timestamps, valueList, dataTypeList, tagsList)
	if err != nil {
		return err
	}
	opts := newInsertOptions(options)
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.InsertRowRecords(ctx, &rpc.InsertRowRecordsReq{
			SessionId:     sessionId,
			Paths:         data.paths,
			Keys:          data.keys,
			ValuesList:    data.valuesList,
			BitmapList:    data.bitmapList,
			DataTypeList:  data.types,
			TagsList:      data.tagsList,
			TimePrecision: opts.precision,
		})
	})
}

func (s *Session) InsertNonAlignedRowRecords(paths []string, timestamps []int64, valueList [][]interface{}, dataTypeList []rpc.DataType, tagsList []map[string]string, options ...InsertOption) error {
	data, err := encodeRows(paths, timestamps, valueList, dataTypeList, tagsList)
	if err != nil {
		return err
	}
	opts := newInsertOptions(options)
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.InsertNonAlignedRowRecords(ctx, &rpc.InsertNonAlignedRowRecordsReq{
			SessionId:     sessionId,
			Paths:         data.paths,
			Keys:          data.keys,
			ValuesList:    data.valuesList,
			BitmapList:    data.bitmapList,
			DataTypeList:  data.types,
			TagsList:      data.tagsList,
			TimePrecision: opts.precision,
		})
	})
}

func (s *Session) InsertColumnRecords(paths []string, timestamps []int64, valueList [][]interface{}, dataTypeList []rpc.DataType, tagsList []map[string]string, options ...InsertOption) error {
	data, err := encodeColumns(paths, timestamps, valueList, dataTypeList, tagsList)
	if err != nil {
		return err
	}
	opts := newInsertOptions(options)
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.InsertColumnRecords(ctx, &rpc.InsertColumnRecordsReq{
			SessionId:     sessionId,
			Paths:         data.paths,
			Keys:          data.keys,
			ValuesList:    data.valuesList,
			BitmapList:    data.bitmapList,
			DataTypeList:  data.types,
			TagsList:      data.tagsList,
			TimePrecision: opts.precision,
		})
	})
}

func (s *Session) InsertNonAlignedColumnRecords(paths []string, timestamps []int64, valueList [][]interface{}, dataTypeList []rpc.DataType, tagsList []map[string]string, options ...InsertOption) error {
	data, err := encodeColumns(paths, timestamps, valueList, dataTypeList, tagsList)
	if err != nil {
		return err
	}
	opts := newInsertOptions(options)
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.InsertNonAlignedColumnRecords(ctx, &rpc.InsertNonAlignedColumnRecordsReq{
			SessionId:     sessionId,
			Paths:         data.paths,
			Keys:          data.keys,
			ValuesList:    data.valuesList,
			BitmapList:    data.bitmapList,
			DataTypeList:  data.types,
			TagsList:      data.tagsList,
			TimePrecision: opts.precision,
		})
	})
}

// encodeRows encodes values given as one slice per timestamp.
func encodeRows(paths []string, timestamps []int64, valueList [][]interface{}, dataTypeList []rpc.DataType, tagsList []map[string]string) (*records, error) {
	if len(timestamps) != len(valueList) {
		return nil, errors.New("the sizes of timestamps and valuesList should be equal")
	}
	data, keyOrder, pathOrder, err := newRecords(paths, timestamps, dataTypeList, tagsList)
	if err != nil {
		return nil, err
	}

	for _, key := range keyOrder {
		values, err := reorder(valueList[key], pathOrder)
		if err != nil {
			return nil, fmt.Errorf("valuesList[%d]: %w", key, err)
		}
		buffer, err := RowValuesToBytes(values, data.types)
		if err != nil {
			return nil, err
		}
		if err = data.append(values, buffer); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// encodeColumns encodes values given as one slice per path.
func encodeColumns(paths []string, timestamps []int64, valueList [][]interface{}, dataTypeList []rpc.DataType, tagsList []map[string]string) (*records, error) {
	if len(paths) != len(valueList) {
		return nil, errors.New("the sizes of paths and valuesList should be equal")
	}
	data, keyOrder, pathOrder, err := newRecords(paths, timestamps, dataTypeList, tagsList)
	if err != nil {
		return nil, err
	}

	for i, path := range pathOrder {
		values, err := reorder(valueList[path], keyOrder)
		if err != nil {
			return nil, fmt.Errorf("valuesList[%d]: %w", path, err)
		}
		buffer, err := ColumnValuesToBytes(values, data.types[i])
		if err != nil {
			return nil, err
		}
		if err = data.append(values, buffer); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// newRecords encodes everything but the values. IGinX wants keys and paths in ascending order, so
// it also returns the order to encode the values in. The parameters are left as they are, for the
// caller to be able to insert them again.
func newRecords(paths []string, timestamps []int64, dataTypeList []rpc.DataType, tagsList []map[string]string) (data *records, keyOrder, pathOrder []int, err error) {
	if len(paths) == 0 || len(timestamps) == 0 {
		return nil, nil, nil, errors.New("invalid insert request")
	}
	if len(paths) != len(dataTypeList) {
		return nil, nil, nil, errors.New("the sizes of paths and dataTypeList should be equal")
	}
	if len(tagsList) != 0 && len(paths) != len(tagsList) {
		return nil, nil, nil, errors.New("the sizes of paths and tagsList should be equal")
	}

	keyOrder = sortedOrder(len(timestamps), func(i, j int) bool { return timestamps[i] < timestamps[j] })
	pathOrder = sortedOrder(len(paths), func(i, j int) bool { return paths[i] < paths[j] })

	sortedTimestamps := make([]int64, 0, len(timestamps))
	for _, i := range keyOrder {
		sortedTimestamps = append(sortedTimestamps, timestamps[i])
	}
	data = &records{}
	if data.keys, err = TimestampsToBytes(sortedTimestamps); err != nil {
		return nil, nil, nil, err
	}
	for _, i := range pathOrder {
		data.paths = append(data.paths, paths[i])
		data.types = append(data.types, dataTypeList[i])
		if len(tagsList) != 0 {
			data.tagsList = append(data.tagsList, tagsList[i])
		}
	}
	return data, keyOrder, pathOrder, nil
}

func (r *records) append(values []interface{}, buffer []byte) error {
	bitmap := NewBitmap(len(values))
	for i, value := range values {
		if value != nil {
			if err := bitmap.Mark(i); err != nil {
				return err
			}
		}
	}
	r.valuesList = append(r.valuesList, buffer)
	r.bitmapList = append(r.bitmapList, bitmap.GetBitmap())
	return nil
}

// sortedOrder returns the indexes of n elements in ascending order of the elements.
func sortedOrder(n int, less func(i, j int) bool) []int {
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return less(order[i], order[j]) })
	return order
}

func reorder(values []interface{}, order []int) ([]interface{}, error) {
	if len(values) != len(order) {
		return nil, fmt.Errorf("expected %d values, got %d", len(order), len(values))
	}
	ret := make([]interface{}, len(values))
	for i, index := range order {
		ret[i] = values[index]
	}
	return ret, nil
}
