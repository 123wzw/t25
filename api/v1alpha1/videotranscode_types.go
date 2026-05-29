package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type VideoTranscodePhase string

const (
	PhasePending   VideoTranscodePhase = "Pending"
	PhaseRunning   VideoTranscodePhase = "Running"
	PhaseCompleted VideoTranscodePhase = "Completed"
	PhaseFailed    VideoTranscodePhase = "Failed"
)

type VideoTranscodeSpec struct {
	VideoPath        string       `json:"videoPath"`
	TargetCodec      string       `json:"targetCodec"`
	OutputPath       string       `json:"outputPath,omitempty"`
	SharedStoragePvc string       `json:"sharedStoragePvc,omitempty"`
	TimeoutSeconds   int32        `json:"timeoutSeconds,omitempty"`
	Deadline         *metav1.Time `json:"deadline,omitempty"`
	MaxRetries       int32        `json:"maxRetries,omitempty"`
}

type VideoTranscodeStatus struct {
	Phase          VideoTranscodePhase `json:"phase,omitempty"`
	VideoDuration  string              `json:"videoDuration,omitempty"`
	VideoDurationMs int64              `json:"videoDurationMs,omitempty"`
	CPURequest     string              `json:"cpuRequest,omitempty"`
	CPULimit       string              `json:"cpuLimit,omitempty"`
	StartTime      *metav1.Time        `json:"startTime,omitempty"`
	CompletionTime *metav1.Time        `json:"completionTime,omitempty"`
	OutputPath     string              `json:"outputPath,omitempty"`
	Error          string              `json:"error,omitempty"`
	RetryCount     int32               `json:"retryCount,omitempty"`
	ResumePoint    string              `json:"resumePoint,omitempty"`
	ResumeCount    int32               `json:"resumeCount,omitempty"`
}

type VideoTranscode struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   VideoTranscodeSpec   `json:"spec,omitempty"`
	Status VideoTranscodeStatus `json:"status,omitempty"`
}

type VideoTranscodeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []VideoTranscode `json:"items"`
}
