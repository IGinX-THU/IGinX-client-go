package client

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/THUIGinX/IGinX-client-go/rpc"
	"gopkg.in/yaml.v3"
)

// CommitTransformJob commits the job of a statement such as COMMIT TRANSFORM JOB "/path/job.yaml"
// and returns its id. The file is read by the client.
func (s *Session) CommitTransformJob(statement string) (int64, error) {
	resp, err := s.executeSQL(statement, nil)
	if err != nil {
		return 0, err
	}
	if resp.GetParseErrorMsg() != "" {
		return 0, errors.New(resp.GetParseErrorMsg())
	}
	if resp.GetJobYamlPath() == "" {
		return 0, errors.New("not a statement that commits a transform job: " + statement)
	}
	return s.CommitTransformJobByYaml(resp.GetJobYamlPath())
}

// CommitTransformJobByYaml commits the job that a YAML file describes and returns its id.
func (s *Session) CommitTransformJobByYaml(path string) (int64, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	req, err := parseTransformJob(content)
	if err != nil {
		return 0, fmt.Errorf("invalid transform job %s: %w", path, err)
	}
	return s.commitTransformJob(req)
}

// CommitTransformTasks commits a job made of the given tasks and returns its id. The file name is
// only needed to export to a file, and the schedule to run the job other than once and right now.
func (s *Session) CommitTransformTasks(tasks []*rpc.TaskInfo, exportType rpc.ExportType, fileName, schedule string, stopOnFailure bool) (int64, error) {
	return s.commitTransformJob(&rpc.CommitTransformJobReq{
		TaskList:      tasks,
		ExportType:    exportType,
		FileName:      optionalString(fileName),
		Schedule:      optionalString(schedule),
		StopOnFailure: &stopOnFailure,
	})
}

func (s *Session) commitTransformJob(req *rpc.CommitTransformJobReq) (int64, error) {
	var resp *rpc.CommitTransformJobResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		req.SessionId = sessionId
		resp, err = s.client.CommitTransformJob(ctx, req)
		return statusOf(resp, err)
	})
	if err != nil {
		return 0, err
	}
	return resp.GetJobId(), nil
}

func (s *Session) QueryTransformJobStatus(jobId int64) (rpc.JobState, error) {
	var resp *rpc.QueryTransformJobStatusResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.QueryTransformJobStatus(ctx, &rpc.QueryTransformJobStatusReq{
			SessionId: sessionId,
			JobId:     jobId,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return rpc.JobState_JOB_UNKNOWN, err
	}
	return resp.GetJobState(), nil
}

// ShowEligibleJob returns the ids of the jobs in the given state, or of all jobs if it is nil,
// grouped by the state they are in.
func (s *Session) ShowEligibleJob(jobState *rpc.JobState) (map[rpc.JobState][]int64, error) {
	var resp *rpc.ShowEligibleJobResp
	err := s.execute(func(ctx context.Context, sessionId int64) (_ *rpc.Status, err error) {
		resp, err = s.client.ShowEligibleJob(ctx, &rpc.ShowEligibleJobReq{
			SessionId: sessionId,
			JobState:  jobState,
		})
		return statusOf(resp, err)
	})
	if err != nil {
		return nil, err
	}
	return resp.GetJobStateMap(), nil
}

func (s *Session) CancelTransformJob(jobId int64) error {
	return s.execute(func(ctx context.Context, sessionId int64) (*rpc.Status, error) {
		return s.client.CancelTransformJob(ctx, &rpc.CancelTransformJobReq{SessionId: sessionId, JobId: jobId})
	})
}

// transformJob is the content of the YAML file of a job. The keys are the ones IGinX documents in
// lower case, as normalizeKeys leaves them.
type transformJob struct {
	TaskList      []transformTask `yaml:"tasklist"`
	ExportType    string          `yaml:"exporttype"`
	ExportFile    string          `yaml:"exportfile"`
	Schedule      string          `yaml:"schedule"`
	StopOnFailure *bool           `yaml:"stoponfailure"`
	Notification  struct {
		Email *transformEmail `yaml:"email"`
	} `yaml:"notification"`
}

type transformTask struct {
	TaskType     string   `yaml:"tasktype"`
	DataFlowType string   `yaml:"dataflowtype"`
	Timeout      int64    `yaml:"timeout"`
	PyTaskName   string   `yaml:"pytaskname"`
	OutputPrefix string   `yaml:"outputprefix"`
	SqlList      []string `yaml:"sqllist"`
}

type transformEmail struct {
	HostName string   `yaml:"hostname"`
	SmtpPort string   `yaml:"smtpport"`
	UserName string   `yaml:"username"`
	Password string   `yaml:"password"`
	From     string   `yaml:"from"`
	To       []string `yaml:"to"`
}

func parseTransformJob(content []byte) (*rpc.CommitTransformJobReq, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(content, &root); err != nil {
		return nil, err
	}
	normalizeKeys(&root)
	var job transformJob
	if err := root.Decode(&job); err != nil {
		return nil, err
	}

	if len(job.TaskList) == 0 {
		return nil, errors.New("taskList is empty")
	}
	exportType, err := parseExportType(job.ExportType)
	if err != nil {
		return nil, err
	}
	stopOnFailure := job.StopOnFailure == nil || *job.StopOnFailure
	req := &rpc.CommitTransformJobReq{
		ExportType:    exportType,
		FileName:      optionalString(job.ExportFile),
		Schedule:      optionalString(job.Schedule),
		StopOnFailure: &stopOnFailure,
	}
	for i, task := range job.TaskList {
		taskInfo, err := task.toTaskInfo()
		if err != nil {
			return nil, fmt.Errorf("taskList[%d]: %w", i, err)
		}
		req.TaskList = append(req.TaskList, taskInfo)
	}
	if email := job.Notification.Email; email != nil {
		smtpPort := email.SmtpPort
		if smtpPort == "" {
			smtpPort = "465"
		}
		req.Notification = &rpc.Notification{Email: &rpc.Email{
			HostName: email.HostName,
			SmtpPort: smtpPort,
			Username: email.UserName,
			Password: email.Password,
			FromAddr: email.From,
			ToAddrs:  email.To,
		}}
	}
	return req, nil
}

func parseExportType(value string) (rpc.ExportType, error) {
	if strings.EqualFold(value, "none") {
		return rpc.ExportType_LOG, nil
	}
	exportType, err := rpc.ExportTypeFromString(strings.ToUpper(value))
	if err != nil {
		return 0, fmt.Errorf("unknown exportType %q", value)
	}
	return exportType, nil
}

func (t transformTask) toTaskInfo() (*rpc.TaskInfo, error) {
	taskType, err := rpc.TaskTypeFromString(strings.ToUpper(t.TaskType))
	if err != nil {
		return nil, fmt.Errorf("unknown taskType %q", t.TaskType)
	}

	task := &rpc.TaskInfo{TaskType: taskType, Timeout: &t.Timeout}
	if taskType == rpc.TaskType_SQL {
		// a SQL task can only be a stream
		task.DataFlowType = rpc.DataFlowType_STREAM
		task.SqlList = t.SqlList
		return task, nil
	}

	task.DataFlowType, err = rpc.DataFlowTypeFromString(strings.ToUpper(t.DataFlowType))
	if err != nil {
		return nil, fmt.Errorf("unknown dataFlowType %q", t.DataFlowType)
	}
	task.PyTaskName = optionalString(t.PyTaskName)
	task.OutputPrefix = optionalString(t.OutputPrefix)
	return task, nil
}

// normalizeKeys makes the keys of a YAML document case-insensitive.
func normalizeKeys(node *yaml.Node) {
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			node.Content[i].Value = strings.ToLower(node.Content[i].Value)
		}
	}
	for _, child := range node.Content {
		normalizeKeys(child)
	}
}
