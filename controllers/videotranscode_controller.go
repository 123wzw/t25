package controllers

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "videotranscode-operator/api/v1alpha1"
)

const (
	LabelOwnerName          = "transcode.example.com/owner-name"
	LabelPodPurpose         = "transcode.example.com/pod-purpose"
	PurposeProbe            = "probe"
	PurposeTranscode        = "transcode"
	DefaultSharedPVC        = "shared-video-storage"
	SharedStorageMount      = "/video"
	FFmpegImage             = "linuxserver/ffmpeg:latest"
	ProbeResultKey          = "duration-seconds"
	ProgressDir             = "/video/.progress"
	DefaultMaxRetries       = 3
	DefaultTimeoutSeconds   = 21600
	MaxConcurrentReconciles = 10
	ResumeSafetyBufferSecs  = 10
)

type VideoTranscodeReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *VideoTranscodeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var vt v1alpha1.VideoTranscode
	if err := r.Get(ctx, req.NamespacedName, &vt); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		logger.Error(err, "unable to fetch VideoTranscode")
		return ctrl.Result{}, err
	}

	if vt.Status.Phase == "" {
		vt.Status.Phase = v1alpha1.PhasePending
		if err := r.Status().Update(ctx, &vt); err != nil {
			logger.Error(err, "failed to set initial phase")
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	switch vt.Status.Phase {
	case v1alpha1.PhasePending:
		return r.handlePending(ctx, &vt)
	case v1alpha1.PhaseRunning:
		return r.handleRunning(ctx, &vt)
	case v1alpha1.PhaseCompleted, v1alpha1.PhaseFailed:
		return r.handleFinished(ctx, &vt)
	default:
		return ctrl.Result{}, nil
	}
}

func (r *VideoTranscodeReconciler) handlePending(ctx context.Context, vt *v1alpha1.VideoTranscode) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	probePodName := fmt.Sprintf("%s-probe", vt.Name)
	var probePod corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Name: probePodName, Namespace: vt.Namespace}, &probePod)

	if errors.IsNotFound(err) {
		logger.Info("Creating probe pod", "pod", probePodName)
		pod := r.createProbePod(vt, probePodName)
		if err := ctrl.SetControllerReference(vt, pod, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, pod); err != nil {
			logger.Error(err, "failed to create probe pod")
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	if err != nil {
		return ctrl.Result{}, err
	}

	if probePod.Status.Phase == corev1.PodSucceeded {
		logger.Info("Probe pod succeeded, reading result from ConfigMap")
		return r.createTranscodePodFromProbe(ctx, vt)
	}

	if probePod.Status.Phase == corev1.PodFailed {
		errMsg := getPodContainerError(&probePod)
		if errMsg == "" {
			errMsg = "Video probe failed"
		}
		vt.Status.Phase = v1alpha1.PhaseFailed
		vt.Status.Error = errMsg
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	if probePod.Status.Phase == corev1.PodPending {
		if isPodUnschedulable(&probePod) {
			vt.Status.Phase = v1alpha1.PhaseFailed
			vt.Status.Error = getPodUnschedulableReason(&probePod)
			if err := r.Status().Update(ctx, vt); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
	}

	if probePod.Status.Phase == corev1.PodRunning {
		if isPodStuck(&probePod, 5*time.Minute) {
			vt.Status.Phase = v1alpha1.PhaseFailed
			vt.Status.Error = "Probe pod stuck in running state too long"
			if err := r.Status().Update(ctx, vt); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
	}

	return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
}

func (r *VideoTranscodeReconciler) createProbePod(vt *v1alpha1.VideoTranscode, name string) *corev1.Pod {
	pvc := vt.Spec.SharedStoragePvc
	if pvc == "" {
		pvc = DefaultSharedPVC
	}

	videoPath := filepath.Join(SharedStorageMount, vt.Spec.VideoPath)
	configMapName := fmt.Sprintf("%s-probe-result", vt.Name)

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: vt.Namespace,
			Labels: map[string]string{
				LabelOwnerName:  vt.Name,
				LabelPodPurpose: PurposeProbe,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Volumes: []corev1.Volume{
				{
					Name: "shared-storage",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: pvc,
						},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:  "ffprobe",
					Image: FFmpegImage,
					Command: []string{
						"sh", "-c",
						fmt.Sprintf(
							`DURATION=$(ffprobe -v quiet -show_entries format=duration -of default=noprint_wrappers=1:nokey=1 "%s") && `+
								`if [ -z "$DURATION" ]; then echo "error: empty duration" >&2 && exit 1; fi && `+
								`kubectl create configmap %s --from-literal=%s="$DURATION" || `+
								`kubectl patch configmap %s --type merge -p '{"data":{"%s":"$DURATION"}}'`,
							videoPath, configMapName, ProbeResultKey, configMapName, ProbeResultKey,
						),
					},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "shared-storage",
							MountPath: SharedStorageMount,
						},
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							"cpu":    resource.MustParse("500m"),
							"memory": resource.MustParse("256Mi"),
						},
						Limits: corev1.ResourceList{
							"cpu":    resource.MustParse("1"),
							"memory": resource.MustParse("512Mi"),
						},
					},
				},
			},
			ServiceAccountName: "videotranscode-operator-probe",
		},
	}
}

func (r *VideoTranscodeReconciler) createTranscodePodFromProbe(ctx context.Context, vt *v1alpha1.VideoTranscode) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	configMapName := fmt.Sprintf("%s-probe-result", vt.Name)
	var cm corev1.ConfigMap
	if err := r.Get(ctx, types.NamespacedName{Name: configMapName, Namespace: vt.Namespace}, &cm); err != nil {
		if errors.IsNotFound(err) {
			logger.Info("Probe result ConfigMap not found yet, requeuing")
			return ctrl.Result{RequeueAfter: 3 * time.Second}, nil
		}
		logger.Error(err, "failed to get probe result ConfigMap")
		return ctrl.Result{}, err
	}

	durationStr, ok := cm.Data[ProbeResultKey]
	if !ok || strings.TrimSpace(durationStr) == "" {
		vt.Status.Phase = v1alpha1.PhaseFailed
		vt.Status.Error = "Probe result missing duration data"
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	durationStr = strings.TrimSpace(durationStr)
	durationSec, err := strconv.ParseFloat(durationStr, 64)
	if err != nil {
		vt.Status.Phase = v1alpha1.PhaseFailed
		vt.Status.Error = fmt.Sprintf("Invalid duration: %s", durationStr)
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	duration := time.Duration(durationSec * float64(time.Second))
	cpuRequest, cpuLimit := calculateCPUCores(duration)

	vt.Status.VideoDuration = formatDuration(duration)
	vt.Status.VideoDurationMs = int64(duration.Milliseconds())
	vt.Status.CPURequest = fmt.Sprintf("%d", cpuRequest)
	vt.Status.CPULimit = fmt.Sprintf("%d", cpuLimit)

	pod := r.createTranscodePod(vt, 0, "")
	if err := ctrl.SetControllerReference(vt, pod, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.Create(ctx, pod); err != nil {
		logger.Error(err, "failed to create transcode pod")
		return ctrl.Result{}, err
	}

	vt.Status.Phase = v1alpha1.PhaseRunning
	vt.Status.StartTime = &metav1.Time{Time: time.Now()}
	vt.Status.OutputPath = getOutputPath(vt.Spec.VideoPath, vt.Spec.OutputPath)

	if err := r.Status().Update(ctx, vt); err != nil {
		logger.Error(err, "failed to update status to Running")
		return ctrl.Result{}, err
	}

	logger.Info("Transcode pod created", "pod", pod.Name, "duration", duration, "cpu", cpuRequest)
	return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}

func (r *VideoTranscodeReconciler) createTranscodePod(vt *v1alpha1.VideoTranscode, resumeFromSec int64, prevOutputFile string) *corev1.Pod {
	pvc := vt.Spec.SharedStoragePvc
	if pvc == "" {
		pvc = DefaultSharedPVC
	}

	inputPath := filepath.Join(SharedStorageMount, vt.Spec.VideoPath)
	outputPath := filepath.Join(SharedStorageMount, getOutputPath(vt.Spec.VideoPath, vt.Spec.OutputPath))
	progressFile := filepath.Join(ProgressDir, vt.Name+".log")
	timeoutSecs := getTimeoutSeconds(vt)

	var ffmpegCmd string
	if resumeFromSec > 0 {
		ffmpegCmd = buildResumeFFmpegCmd(inputPath, outputPath, progressFile, prevOutputFile, resumeFromSec, vt.Status.VideoDurationMs)
	} else {
		ffmpegCmd = buildInitialFFmpegCmd(inputPath, outputPath, progressFile)
	}

	podName := fmt.Sprintf("%s-transcode-%d", vt.Name, vt.Status.ResumeCount)

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: vt.Namespace,
			Labels: map[string]string{
				LabelOwnerName:  vt.Name,
				LabelPodPurpose: PurposeTranscode,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:         corev1.RestartPolicyNever,
			ActiveDeadlineSeconds: ptr(timeoutSecs),
			InitContainers: []corev1.Container{
				{
					Name:  "prepare-progress-dir",
					Image: FFmpegImage,
					Command: []string{
						"sh", "-c",
						fmt.Sprintf("mkdir -p %s && mkdir -p %s", ProgressDir, filepath.Dir(outputPath)),
					},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "shared-storage",
							MountPath: SharedStorageMount,
						},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "shared-storage",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: pvc,
						},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:    "ffmpeg",
					Image:   FFmpegImage,
					Command: []string{"sh", "-c", ffmpegCmd},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "shared-storage",
							MountPath: SharedStorageMount,
						},
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							"cpu":    resource.MustParse(vt.Status.CPURequest),
							"memory": resource.MustParse("2Gi"),
						},
						Limits: corev1.ResourceList{
							"cpu":    resource.MustParse(vt.Status.CPULimit),
							"memory": resource.MustParse("4Gi"),
						},
					},
				},
			},
		},
	}
}

func buildInitialFFmpegCmd(inputPath, outputPath, progressFile string) string {
	return fmt.Sprintf(
		`ffmpeg -i "%s" `+
			`-c:v libx265 -crf 28 `+
			`-c:a aac -b:a 128k `+
			`-movflags +frag_keyframe+empty_moov `+
			`-progress "%s" `+
			`-y "%s"`,
		inputPath, progressFile, outputPath,
	)
}

func buildResumeFFmpegCmd(inputPath, outputPath, progressFile, prevOutputFile string, resumeFromSec, totalDurationMs int64) string {
	resumeTimeStr := formatSecondsToHMS(resumeFromSec)

	totalDurationSec := totalDurationMs / 1000
	toSec := totalDurationSec + 5

	return fmt.Sprintf(
		`PREV="%s" && `+
			`if [ -f "$PREV" ]; then mv "$PREV" "${PREV}.partial"; fi && `+
			`ffmpeg -ss %s -to %d `+
			`-i "%s" `+
			`-c:v libx265 -crf 28 `+
			`-c:a aac -b:a 128k `+
			`-movflags +frag_keyframe+empty_moov `+
			`-progress "%s" `+
			`-y "%s" && `+
			`if [ -f "${PREV}.partial" ]; then `+
			`echo "file '${PREV}.partial'" > /tmp/concat.txt && `+
			`echo "file '%s'" >> /tmp/concat.txt && `+
			`ffmpeg -f concat -safe 0 -i /tmp/concat.txt -c copy -movflags +faststart -y "/tmp/final.mp4" && `+
			`mv /tmp/final.mp4 "${PREV}" && rm -f "${PREV}.partial" "%s" /tmp/concat.txt; `+
			`fi`,
		prevOutputFile,
		resumeTimeStr, toSec,
		inputPath,
		progressFile,
		outputPath,
		outputPath,
		outputPath,
	)
}

func (r *VideoTranscodeReconciler) handleRunning(ctx context.Context, vt *v1alpha1.VideoTranscode) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	if err := r.checkDeadline(ctx, vt); err != nil {
		return ctrl.Result{}, err
	}
	if vt.Status.Phase != v1alpha1.PhaseRunning {
		return ctrl.Result{}, nil
	}

	if err := r.checkTimeout(ctx, vt); err != nil {
		return ctrl.Result{}, err
	}
	if vt.Status.Phase != v1alpha1.PhaseRunning {
		return ctrl.Result{}, nil
	}

	podName := fmt.Sprintf("%s-transcode-%d", vt.Name, vt.Status.ResumeCount)
	var transcodePod corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Name: podName, Namespace: vt.Namespace}, &transcodePod)

	if errors.IsNotFound(err) {
		logger.Info("Transcode pod not found while CR is Running, marking as Failed")
		vt.Status.Phase = v1alpha1.PhaseFailed
		vt.Status.Error = "Transcode pod was deleted unexpectedly"
		vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	if err != nil {
		return ctrl.Result{}, err
	}

	if isPodEvicted(&transcodePod) {
		return r.handleEviction(ctx, vt, &transcodePod)
	}

	switch transcodePod.Status.Phase {
	case corev1.PodSucceeded:
		logger.Info("Transcode completed successfully")
		vt.Status.Phase = v1alpha1.PhaseCompleted
		vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil

	case corev1.PodFailed:
		errMsg := getPodContainerError(&transcodePod)
		if errMsg == "" {
			errMsg = "Transcode pod failed"
		}
		logger.Info("Transcode failed", "error", errMsg)
		vt.Status.Phase = v1alpha1.PhaseFailed
		vt.Status.Error = errMsg
		vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil

	case corev1.PodRunning:
		for _, cs := range transcodePod.Status.ContainerStatuses {
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
				errMsg := fmt.Sprintf("Container %s exited with code %d: %s",
					cs.Name, cs.State.Terminated.ExitCode, cs.State.Terminated.Message)
				vt.Status.Phase = v1alpha1.PhaseFailed
				vt.Status.Error = errMsg
				vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
				if err := r.Status().Update(ctx, vt); err != nil {
					return ctrl.Result{}, err
				}
				return ctrl.Result{Requeue: true}, nil
			}
		}

	case corev1.PodPending:
		if isPodUnschedulable(&transcodePod) {
			reason := getPodUnschedulableReason(&transcodePod)
			vt.Status.Phase = v1alpha1.PhaseFailed
			vt.Status.Error = reason
			vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
			if err := r.Status().Update(ctx, vt); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{Requeue: true}, nil
		}
	}

	return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}

func (r *VideoTranscodeReconciler) checkDeadline(ctx context.Context, vt *v1alpha1.VideoTranscode) error {
	if vt.Spec.Deadline != nil {
		if time.Now().After(vt.Spec.Deadline.Time) && vt.Status.Phase != v1alpha1.PhaseCompleted {
			vt.Status.Phase = v1alpha1.PhaseFailed
			vt.Status.Error = fmt.Sprintf("Task exceeded deadline %s", vt.Spec.Deadline.Format(time.RFC3339))
			vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
			return r.Status().Update(ctx, vt)
		}
	}
	return nil
}

func (r *VideoTranscodeReconciler) checkTimeout(ctx context.Context, vt *v1alpha1.VideoTranscode) error {
	if vt.Status.StartTime != nil {
		timeout := time.Duration(getTimeoutSeconds(vt)) * time.Second
		elapsed := time.Since(vt.Status.StartTime.Time)
		if elapsed > timeout {
			vt.Status.Phase = v1alpha1.PhaseFailed
			vt.Status.Error = fmt.Sprintf("Transcode timed out after %v", timeout)
			vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
			return r.Status().Update(ctx, vt)
		}
	}
	return nil
}

func (r *VideoTranscodeReconciler) handleEviction(ctx context.Context, vt *v1alpha1.VideoTranscode, pod *corev1.Pod) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	maxRetries := getMaxRetries(vt)
	if vt.Status.ResumeCount >= maxRetries {
		logger.Info("Max resume retries exceeded", "resumeCount", vt.Status.ResumeCount, "maxRetries", maxRetries)
		vt.Status.Phase = v1alpha1.PhaseFailed
		vt.Status.Error = fmt.Sprintf("Pod evicted and max resume retries (%d) exceeded", maxRetries)
		vt.Status.CompletionTime = &metav1.Time{Time: time.Now()}
		if err := r.Status().Update(ctx, vt); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	progressReaderName := fmt.Sprintf("%s-progress-reader", vt.Name)
	var existingJob corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Name: progressReaderName, Namespace: vt.Namespace}, &existingJob)

	if errors.IsNotFound(err) {
		logger.Info("Pod evicted, creating progress reader pod", "evictedPod", pod.Name)
		readerPod := r.createProgressReaderPod(vt, progressReaderName)
		if err := ctrl.SetControllerReference(vt, readerPod, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, readerPod); err != nil {
			logger.Error(err, "failed to create progress reader pod")
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	if err != nil {
		return ctrl.Result{}, err
	}

	if existingJob.Status.Phase == corev1.PodSucceeded {
		logger.Info("Progress reader succeeded, creating resume pod")
		return r.createResumePod(ctx, vt)
	}

	if existingJob.Status.Phase == corev1.PodFailed {
		logger.Info("Progress reader failed, creating resume pod with zero checkpoint")
		return r.createResumePod(ctx, vt)
	}

	return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
}

func (r *VideoTranscodeReconciler) createProgressReaderPod(vt *v1alpha1.VideoTranscode, name string) *corev1.Pod {
	pvc := vt.Spec.SharedStoragePvc
	if pvc == "" {
		pvc = DefaultSharedPVC
	}

	progressFile := filepath.Join(ProgressDir, vt.Name+".log")
	configMapName := fmt.Sprintf("%s-resume-point", vt.Name)

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: vt.Namespace,
			Labels: map[string]string{
				LabelOwnerName:  vt.Name,
				LabelPodPurpose: "progress-reader",
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Volumes: []corev1.Volume{
				{
					Name: "shared-storage",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: pvc,
						},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:  "progress-reader",
					Image: FFmpegImage,
					Command: []string{
						"sh", "-c",
						fmt.Sprintf(
							`PROGRESS_FILE="%s" && `+
								`RESUME_SECS=0 && `+
								`if [ -f "$PROGRESS_FILE" ]; then `+
								`LAST_MS=$(grep "^out_time_ms=" "$PROGRESS_FILE" | tail -1 | cut -d= -f2 | tr -d '[:space:]') && `+
								`if [ -n "$LAST_MS" ] && [ "$LAST_MS" -gt 0 ] 2>/dev/null; then `+
								`BUFFER_US=%d && `+
								`ADJUSTED=$((LAST_MS - BUFFER_US)) && `+
								`if [ "$ADJUSTED" -gt 0 ]; then RESUME_SECS=$((ADJUSTED / 1000000)); fi; fi; fi && `+
								`kubectl create configmap %s --from-literal=resume-seconds="$RESUME_SECS" || `+
								`kubectl patch configmap %s --type merge -p '{"data":{"resume-seconds":"$RESUME_SECS"}}'`,
							progressFile,
							ResumeSafetyBufferSecs*1000000,
							configMapName, configMapName,
						),
					},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "shared-storage",
							MountPath: SharedStorageMount,
						},
					},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							"cpu":    resource.MustParse("100m"),
							"memory": resource.MustParse("128Mi"),
						},
						Limits: corev1.ResourceList{
							"cpu":    resource.MustParse("200m"),
							"memory": resource.MustParse("256Mi"),
						},
					},
				},
			},
			ServiceAccountName: "videotranscode-operator-probe",
		},
	}
}

func (r *VideoTranscodeReconciler) createResumePod(ctx context.Context, vt *v1alpha1.VideoTranscode) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	resumeFromSec := int64(0)

	configMapName := fmt.Sprintf("%s-resume-point", vt.Name)
	var cm corev1.ConfigMap
	if err := r.Get(ctx, types.NamespacedName{Name: configMapName, Namespace: vt.Namespace}, &cm); err == nil {
		if val, ok := cm.Data["resume-seconds"]; ok {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64); err == nil && parsed > 0 {
				resumeFromSec = parsed
			}
		}
	}

	vt.Status.ResumePoint = formatSecondsToHMS(resumeFromSec)
	vt.Status.ResumeCount++
	vt.Status.RetryCount++

	outputPath := getOutputPath(vt.Spec.VideoPath, vt.Spec.OutputPath)
	prevOutputFile := filepath.Join(SharedStorageMount, outputPath)

	pod := r.createTranscodePod(vt, resumeFromSec, prevOutputFile)
	if err := ctrl.SetControllerReference(vt, pod, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.Create(ctx, pod); err != nil {
		logger.Error(err, "failed to create resume transcode pod")
		return ctrl.Result{}, err
	}

	if err := r.Status().Update(ctx, vt); err != nil {
		logger.Error(err, "failed to update status for resume")
		return ctrl.Result{}, err
	}

	logger.Info("Resume transcode pod created", "pod", pod.Name, "resumeFrom", vt.Status.ResumePoint, "resumeCount", vt.Status.ResumeCount)
	return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
}

func (r *VideoTranscodeReconciler) handleFinished(ctx context.Context, vt *v1alpha1.VideoTranscode) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	pods := &corev1.PodList{}
	labelSelector := client.MatchingLabels{LabelOwnerName: vt.Name}
	if err := r.List(ctx, pods, client.InNamespace(vt.Namespace), labelSelector); err != nil {
		return ctrl.Result{}, err
	}

	for _, pod := range pods.Items {
		logger.Info("Cleaning up pod", "pod", pod.Name)
		if err := r.Delete(ctx, &pod, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
			if !errors.IsNotFound(err) {
				logger.Error(err, "failed to delete pod", "pod", pod.Name)
				return ctrl.Result{}, err
			}
		}
	}

	for _, suffix := range []string{"probe-result", "resume-point"} {
		cmName := fmt.Sprintf("%s-%s", vt.Name, suffix)
		var cm corev1.ConfigMap
		if err := r.Get(ctx, types.NamespacedName{Name: cmName, Namespace: vt.Namespace}, &cm); err == nil {
			if err := r.Delete(ctx, &cm); err != nil && !errors.IsNotFound(err) {
				logger.Error(err, "failed to delete ConfigMap", "configmap", cmName)
			}
		}
	}

	return ctrl.Result{}, nil
}

func isPodEvicted(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodFailed && pod.Status.Reason == "Evicted" {
		return true
	}
	for _, cs := range pod.Status.Conditions {
		if cs.Reason == "Evicted" {
			return true
		}
	}
	return false
}

func getPodContainerError(pod *corev1.Pod) string {
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
			msg := cs.State.Terminated.Message
			if msg == "" {
				msg = fmt.Sprintf("container %s exited with code %d", cs.Name, cs.State.Terminated.ExitCode)
			}
			return msg
		}
	}
	if pod.Status.Message != "" {
		return pod.Status.Message
	}
	return ""
}

func isPodUnschedulable(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == "Unschedulable" {
			return true
		}
	}
	return false
}

func getPodUnschedulableReason(pod *corev1.Pod) string {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse {
			return fmt.Sprintf("Pod unschedulable: %s", cond.Message)
		}
	}
	return "Pod unschedulable"
}

func isPodStuck(pod *corev1.Pod, maxDuration time.Duration) bool {
	if pod.Status.StartTime == nil {
		return false
	}
	return time.Since(pod.Status.StartTime.Time) > maxDuration
}

func calculateCPUCores(duration time.Duration) (int64, int64) {
	minutes := duration.Minutes()
	var cpuCores int64
	switch {
	case minutes <= 5:
		cpuCores = 2
	case minutes <= 15:
		cpuCores = 4
	case minutes <= 30:
		cpuCores = 6
	case minutes <= 60:
		cpuCores = 8
	default:
		cpuCores = 12
	}
	return cpuCores, cpuCores + 1
}

func formatDuration(d time.Duration) string {
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	s := int(d.Seconds()) % 60
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

func formatSecondsToHMS(seconds int64) string {
	h := seconds / 3600
	m := (seconds % 3600) / 60
	s := seconds % 60
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

func getOutputPath(inputPath, specifiedPath string) string {
	if specifiedPath != "" {
		return specifiedPath
	}
	ext := filepath.Ext(inputPath)
	base := strings.TrimSuffix(inputPath, ext)
	return base + "_h265" + ext
}

func getTimeoutSeconds(vt *v1alpha1.VideoTranscode) int64 {
	if vt.Spec.TimeoutSeconds > 0 {
		return int64(vt.Spec.TimeoutSeconds)
	}
	return DefaultTimeoutSeconds
}

func getMaxRetries(vt *v1alpha1.VideoTranscode) int32 {
	if vt.Spec.MaxRetries > 0 {
		return vt.Spec.MaxRetries
	}
	return DefaultMaxRetries
}

func ptr[T any](v T) *T {
	return &v
}

func (r *VideoTranscodeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.VideoTranscode{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.ConfigMap{}).
		WithEventFilter(predicateResourceChange()).
		WithOptions(ctrl.Options{
			MaxConcurrentReconciles: MaxConcurrentReconciles,
		}).
		Complete(r)
}
