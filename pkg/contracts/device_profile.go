package contracts

import "time"

// DeviceProfile holds operator-maintained metadata. It conveys no credentials or permissions.
type DeviceProfile struct {
	Name               string              `json:"name,omitempty"`
	IP                 string              `json:"ip,omitempty"`
	OS                 string              `json:"os,omitempty"`
	LinuxDistro        string              `json:"linux_distro,omitempty"`
	PackageManagers    []string            `json:"package_managers,omitempty"`
	AURHelpers         []string            `json:"aur_helpers,omitempty"`
	ModelProviders     []string            `json:"model_providers,omitempty"`
	HeadlessClients    []string            `json:"headless_clients,omitempty"`
	WorkerCapabilities *WorkerCapabilities `json:"worker_capabilities,omitempty"`
	Notes              string              `json:"notes,omitempty"`
}

type WorkerCapabilities struct {
	CodeWorker       bool   `json:"code_worker,omitempty"`
	SandboxRuntime   string `json:"sandbox_runtime,omitempty"`
	LayerFSAvailable bool   `json:"layerfs_available,omitempty"`
	GitWorkspaceMode string `json:"git_workspace_mode,omitempty"`
	MaxActiveRuns    int    `json:"max_active_runs,omitempty"`
}

// DeviceProfileInfo adds server-maintained state to a fleet response.
type DeviceProfileInfo struct {
	DeviceProfile
	Managed   bool       `json:"managed,omitempty"`
	Detached  bool       `json:"detached,omitempty"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}
