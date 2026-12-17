package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/tasks"
	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/utils"

	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/entity"
	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/repo"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

const INCREMENTAL = "incremental"
const FULL = "full"
const GRANULAR = "granular"
const defaultStorageName = "default"
const COMMONBACKUP = "backup"
const INCREMENTALBACKUP = "incremental backup"
const COMMONRESTORE = "restore"
const INCREMENTALRESTORE = "incremental restore"

var (
	ErrVaultNotFound    = errors.New("vault not found")
	ErrVaultLocked      = errors.New("vault locked")
	ErrBackupNotRunning = errors.New("backup not running")
	ErrIllegalState     = errors.New("illegal state")
)

//go:generate mockgen -source=backup-daemon.go -destination=../controller/backup-daemon-mock.go -package=controller
type BackupDaemonUseCase interface {
	EnqueueBackup(ctx context.Context, request entity.BackupRequest) (entity.BackupResponse, error)
	RestoreBackup(ctx context.Context, request entity.RestoreRequest) (entity.RestoreResponse, error)
	EnqueueEviction(ctx context.Context, request entity.EvictRequest) error
	RemoveBackup(ctx context.Context, request entity.EvictByVaultRequest) error
	RemoveBackupV2(ctx context.Context, request entity.EvictByVaultV2Request) error
	RemoveRestoreV2(ctx context.Context, request entity.EvictByVaultV2Request) error
	GetJobStatus(ctx context.Context, request entity.JobStatusRequest) (entity.JobStatusResponse, error)
	CreateS3PresignedURL(ctx context.Context, request entity.S3PresignedURLRequest) (entity.S3PresignedURLResponse, error)
	ListBackups(ctx context.Context, procType string) ([]string, error)
	GetBackupStats(ctx context.Context, vaultName string, ts string, backupPath string, procType string) (result map[string]interface{}, err error)
	ListBackup(ctx context.Context, procType string, vaultPath string) (result map[string]interface{}, err error)
	GetHealth(ctx context.Context, procType string) (entity.HealthResponse, error)
	Ready(ctx context.Context) error
	Find(ctx context.Context, request entity.FindRequest) (map[string]interface{}, error)
	UpdateEvictionPolicy(ctx context.Context, request entity.EvictionPolicyRequest) error
	TerminateBackup(ctx context.Context, request entity.TerminateRequest) error
	GetQueueSize() int
	DownloadBackup(ctx context.Context, backupID string) (string, func(), error)
}
type restoreVaultResult struct {
	vault              entity.Vault
	vaultFolder        string
	needsDownloadCheck bool
}

type BackupDaemon struct {
	storageRepo repo.StorageRepository
	// fullStorageRepo holds full backups; for the incremental daemon it differs
	// from storageRepo and is consulted to find the base for an incremental backup.
	fullStorageRepo     repo.StorageRepository
	incremental         *BackupDaemon
	chainMu             sync.Mutex
	dbRepo              repo.DBRepository
	taskPool            tasks.TaskPoolRepository
	s3Client            utils.S3ClientRepository
	s3Registry          utils.S3AliasRegistry
	executor            tasks.CommandExecutor
	s3Enable            bool
	logger              *zap.SugaredLogger
	resolveRestoreVault func(ctx context.Context, request entity.RestoreRequest, external bool) (restoreVaultResult, error)
}

func NewBackupDaemon(storageRepo repo.StorageRepository, dbRepo repo.DBRepository,
	taskPool tasks.TaskPoolRepository, s3Client utils.S3ClientRepository, executor tasks.CommandExecutor,
	s3Enable bool, logger *zap.SugaredLogger) *BackupDaemon {
	return NewIncrementalBackupDaemon(storageRepo, storageRepo, dbRepo, taskPool, s3Client, executor, s3Enable, logger)
}

// NewIncrementalBackupDaemon creates a daemon whose own backups live in storageRepo
// while full backups live in fullStorageRepo.
func NewIncrementalBackupDaemon(storageRepo repo.StorageRepository, fullStorageRepo repo.StorageRepository,
	dbRepo repo.DBRepository, taskPool tasks.TaskPoolRepository, s3Client utils.S3ClientRepository,
	executor tasks.CommandExecutor, s3Enable bool, logger *zap.SugaredLogger) *BackupDaemon {
	d := &BackupDaemon{
		storageRepo:     storageRepo,
		fullStorageRepo: fullStorageRepo,
		dbRepo:          dbRepo,
		taskPool:        taskPool,
		s3Client:        s3Client,
		executor:        executor,
		s3Enable:        s3Enable,
		logger:          logger,
	}
	d.resolveRestoreVault = d.resolveRestoreVaultDefault
	return d
}

func (b *BackupDaemon) fullRepo() repo.StorageRepository {
	if b.fullStorageRepo != nil {
		return b.fullStorageRepo
	}
	return b.storageRepo
}

func (b *BackupDaemon) backupSucceeded(ctx context.Context, vaultID string) (bool, error) {
	job, err := b.dbRepo.SelectEverything(ctx, vaultID)
	if errors.Is(err, repo.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to check backup status: %w", err)
	}
	return job.Status == "Successful", nil
}

// listIncrementalBaseTS returns the latest successful backup timestamp per storage.
func (b *BackupDaemon) listIncrementalBaseTS(ctx context.Context, externalBackupPath string, dirType string) ([]string, error) {
	full := b.fullRepo()
	stores := []repo.StorageRepository{full}
	if externalBackupPath == "" && full != b.storageRepo {
		stores = append(stores, b.storageRepo)
	}

	var ts []string
	for _, store := range stores {
		vaults, err := store.List(dirType, externalBackupPath)
		if errors.Is(err, repo.ErrNoVaults) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to list %s backup err: %w", dirType, err)
		}
		for i := len(vaults) - 1; i >= 0; i-- {
			ok, err := b.backupSucceeded(ctx, filepath.Base(vaults[i].Folder))
			if err != nil {
				return nil, err
			}
			if ok {
				ts = append(ts, strconv.FormatInt(vaults[i].TimeStamp, 10))
				break
			}
		}
	}
	return ts, nil
}

func (b *BackupDaemon) resolveS3Client(storageName string) (utils.S3ClientRepository, error) {
	if storageName == "" {
		storageName = defaultStorageName
	}
	if b.s3Registry != nil {
		return b.s3Registry.Get(storageName)
	}
	if b.s3Client != nil {
		return b.s3Client, nil
	}
	return nil, fmt.Errorf("no s3 client available for storage %q", storageName)
}

func (b *BackupDaemon) ListBackups(ctx context.Context, procType string) (backups []string, err error) {
	return b.storageRepo.ListVaultNames(false, repo.ALL, "")
}

func (b *BackupDaemon) ListBackup(ctx context.Context, procType string, vaultPath string) (result map[string]interface{}, err error) {
	return b.GetBackupStats(ctx, vaultPath, "", "", procType)
}

func (b *BackupDaemon) GetBackupStats(ctx context.Context, vaultName string, ts string, backupPath string, procType string) (result map[string]interface{}, err error) {
	result = make(map[string]interface{})
	name := vaultName
	backupType := "all"

	if backupPath != "" {
		backupType = "full"
	}

	// Determine vault name if not provided
	if name != "" {
		listed, err := b.storageRepo.ListVaultNames(false, backupType, backupPath)
		if err != nil {
			return result, fmt.Errorf("failed to list backups: %v", err)
		}

		found := false
		for _, v := range listed {
			if v == name {
				found = true
				break
			}
		}

		if !found {
			return result, fmt.Errorf("backup %s not found", name)
		}

	} else if ts != "" {
		name, err = b.storageRepo.FindByTS(ts, backupType, backupPath)
		if err != nil || name == "" {
			return result, fmt.Errorf("backup with ts %s or newer not found", ts)
		}

	} else {
		return result, fmt.Errorf("backup name or ts not found")
	}

	vaultObj := b.storageRepo.GetVault(name, backupPath != "", backupPath, "", false)
	var metricErr error

	vaultObj.Metrics, metricErr = b.storageRepo.LoadMetrics(vaultObj)
	if metricErr != nil {
		b.logger.Debugf(metricErr.Error())
	}

	if vaultObj.IsGranular {
		dbList, err := b.executor.GetBackupDBs(vaultObj.Folder)
		if err != nil {
			if b.s3Enable {
				s3Prefix := strings.TrimLeft(filepath.ToSlash(vaultObj.Folder), "/")
				if s3Prefix != "" {
					parent := strings.TrimRight(s3Prefix, "/") + "/"
					prefixes, listErr := b.s3Client.ListCommonPrefixes(ctx, s3Prefix)
					if listErr != nil {
						b.logger.Warnf("failed to list granular DBs from S3: %v", listErr)
					} else {
						for _, p := range prefixes {
							dbName := strings.TrimSuffix(strings.TrimPrefix(p, parent), "/")
							if dbName != "" {
								dbList = append(dbList, dbName)
							}
						}
					}
				} else {
					b.logger.Warnf("failed to list granular DBs: %v", err)
				}
			}
		}
		result["db_list"] = dbList
	} else {
		result["db_list"] = fmt.Sprintf("%s backup", procType)
	}

	for k, v := range vaultObj.ToMap() {
		result[k] = v
	}

	for k, v := range vaultObj.Metrics {
		result[k] = v
	}
	result["id"] = name
	if s, ok := result["size"]; ok {
		result["size"] = fmt.Sprintf("%vb", s)
	} else {
		result["size"] = "Unknown"
	}

	if t, ok := result["spent_time"]; ok {
		result["spent_time"] = fmt.Sprintf("%vms", t)
	} else {
		result["spent_time"] = "Unknown"
	}

	if _, ok := result["exit_code"]; !ok {
		result["exit_code"] = 0
	}

	failed := b.convertInterfaceToBool(result["failed"])
	locked := b.convertInterfaceToBool(result["locked"])
	_, hasException := result["exception"]

	result["valid"] = !failed && !locked && !hasException
	result["evictable"] = vaultObj.IsEvictable

	if b.storageRepo.HasCustomVars(vaultObj) {
		result["custom_vars"] = b.storageRepo.LoadCustomVariables(vaultObj)
	}

	b.logger.Debugf("Backup stats for backup %s: %+v", name, result)

	return result, nil
}

func (b *BackupDaemon) EnqueueBackup(ctx context.Context, request entity.BackupRequest) (entity.BackupResponse, error) {
	dirType := repo.FULL
	if len(request.DBs) > 0 && len(request.ExternalBackupPath) == 0 {
		dirType = repo.ALL
	}
	var commonTS []string
	var err error
	if request.ProcType == INCREMENTAL {
		b.chainMu.Lock()
		defer b.chainMu.Unlock()
		commonTS, err = b.listIncrementalBaseTS(ctx, request.ExternalBackupPath, dirType)
		if err != nil {
			return entity.BackupResponse{}, err
		}
	}

	sort.Slice(commonTS, func(i, j int) bool {
		ti, _ := strconv.ParseInt(commonTS[i], 10, 64)
		tj, _ := strconv.ParseInt(commonTS[j], 10, 64)
		return ti > tj
	})

	if request.CustomVars == nil {
		request.CustomVars = make(map[string]string)
	} else if request.ProcType == INCREMENTAL {
		request.CustomVars = maps.Clone(request.CustomVars)
	}
	if request.ProcType == INCREMENTAL && len(commonTS) == 0 {
		return entity.BackupResponse{}, fmt.Errorf(
			"existing backups not found, previous full or incremental backup must exist before doing incremental backup: %w",
			ErrIllegalState,
		)
	}
	if len(commonTS) > 0 {
		request.CustomVars["start_ts"] = commonTS[0]
	}
	var isGranular bool
	if len(request.DBs) > 0 {
		isGranular = true
	}
	action := getBackupAction(request.ProcType)
	var isExternal bool
	if len(request.ExternalBackupPath) > 0 {
		isExternal = true
	}
	blobPath := strings.TrimLeft(strings.TrimSpace(request.CustomVars["blob_path"]), "/")

	allowEviction := true
	if request.AllowEviction != "" {
		allowEviction, err = strconv.ParseBool(request.AllowEviction)
		if err != nil {
			return entity.BackupResponse{}, fmt.Errorf("failed to parse allow eviction err: %w", err)
		}
	}
	var vault entity.Vault

	if blobPath != "" {
		vault, err = b.storageRepo.OpenVault("", allowEviction, isGranular, request.Sharded, false, "", request.Prefix, blobPath)
	} else {
		vault, err = b.storageRepo.OpenVault(request.ExternalBackupPath, allowEviction, isGranular, request.Sharded, isExternal, request.ExternalBackupPath, request.Prefix, "")
	}

	if err != nil {
		return entity.BackupResponse{}, err
	}

	backupID := filepath.Base(vault.Folder)
	dbNames := make([]string, 0, len(request.DBs))
	for _, d := range request.DBs {
		if d.SimpleName != "" {
			dbNames = append(dbNames, d.SimpleName)
		}
	}
	dbsJSON, _ := json.Marshal(dbNames)

	creationTime := GetTimeCreationNow()
	job := entity.Job{TaskID: backupID, Type: action, Status: "Queued", Vault: backupID, Err: "", StorageName: request.CustomVars["storageName"], BlobPath: request.CustomVars["blob_path"], Databases: string(dbsJSON), CreationTime: creationTime}

	if err = b.dbRepo.UpdateJob(ctx, job); err != nil {
		return entity.BackupResponse{}, fmt.Errorf("failed to update job err: %w", err)
	}

	task := tasks.Task{
		Type:        "backup",
		ProcType:    request.ProcType,
		Vault:       vault,
		DBs:         request.DBs,
		CustomVars:  request.CustomVars,
		Job:         job,
		IsScheduled: request.IsScheduled,
	}
	b.taskPool.EnqueueTask(task)

	return entity.BackupResponse{
		BackupID:     backupID,
		CreationTime: creationTime,
	}, nil
}

func (d *BackupDaemon) resolveRestoreVaultDefault(ctx context.Context, request entity.RestoreRequest, external bool) (restoreVaultResult, error) {

	var vault entity.Vault
	if len(request.Vault) > 0 {
		vault = d.storageRepo.GetVault(request.Vault, external, request.ExternalBackupPath, "", false)
	} else {
		vaultName, err := d.storageRepo.FindByTS(request.TimeStamp, repo.ALL, "")
		if err != nil {
			return restoreVaultResult{}, fmt.Errorf("failed to find backup by ts %s err: %w", request.TimeStamp, err)
		}
		vault = d.storageRepo.GetVault(vaultName, external, request.ExternalBackupPath, "", false)
	}

	if vault.Folder == "" {
		return restoreVaultResult{}, fmt.Errorf("backup %s not found in storage: %w", request.Vault, ErrVaultNotFound)
	}

	vaultFolder := vault.Folder

	if d.s3Enable {
		if err := d.s3Client.DownloadFolder(ctx, vaultFolder, ""); err != nil {
			return restoreVaultResult{}, fmt.Errorf("failed to download backup err: %w", err)
		}
	}

	return restoreVaultResult{
		vault:              vault,
		vaultFolder:        vaultFolder,
		needsDownloadCheck: d.s3Enable,
	}, nil
}

func (b *BackupDaemon) RestoreBackup(ctx context.Context, request entity.RestoreRequest) (entity.RestoreResponse, error) {
	if request.CustomVars == nil {
		request.CustomVars = make(map[string]string)
	}
	action := getRestoreAction(request.ProcType)
	taskID := uuid.New().String()
	dbNames := make([]string, 0, len(request.DBs))
	for _, d := range request.DBs {
		if d.SimpleName != "" {
			if newName, ok := request.ChangeDbNames[d.SimpleName]; ok {
				dbNames = append(dbNames, newName)
			} else {
				dbNames = append(dbNames, d.SimpleName)
			}
		}
	}
	dbsJSON, _ := json.Marshal(dbNames)

	storageName := request.CustomVars["storageName"]
	blobPath := request.CustomVars["blob_path"]
	dryRun := request.CustomVars["dryRun"] == "true"

	var restoreDBsJSON []byte
	if len(request.RestoreDBMaps) > 0 {
		var err error
		restoreDBsJSON, err = json.Marshal(request.RestoreDBMaps)
		if err != nil {
			b.logger.Errorf("Failed to marshal RestoreDBMaps for restore request: %v", err)
			return entity.RestoreResponse{}, fmt.Errorf("failed to marshal RestoreDBMaps: %w", err)
		}
	}

	creationTime := GetTimeCreationNow()
	job := entity.Job{
		TaskID:           taskID,
		Type:             action,
		Status:           "Queued",
		Vault:            "",
		Err:              "",
		StorageName:      storageName,
		BlobPath:         blobPath,
		Databases:        string(dbsJSON),
		CreationTime:     creationTime,
		RestoreDatabases: string(restoreDBsJSON),
	}
	if !dryRun {
		err := b.dbRepo.UpdateJob(ctx, job)
		if err != nil {
			return entity.RestoreResponse{}, fmt.Errorf("failed to update job err: %w", err)
		}
	} else {
		b.logger.Info("Dry run mode, skipping database update")
	}

	external := len(request.ExternalBackupPath) > 0
	result, err := b.resolveRestoreVault(ctx, request, external)
	if err != nil {
		return entity.RestoreResponse{}, err
	}
	vault := result.vault
	vaultFolder := result.vaultFolder

	if result.needsDownloadCheck {
		entries, err := os.ReadDir(vaultFolder)
		if err != nil {
			return entity.RestoreResponse{}, fmt.Errorf("failed to read restore dir %s after download: %w", vaultFolder, err)
		}
		if len(entries) == 0 {
			return entity.RestoreResponse{}, fmt.Errorf("backup %s not found in s3 prefix=%s: %w", request.Vault, path.Join(blobPath, request.Vault), ErrVaultNotFound)
		}
	}

	if dryRun && len(request.DBs) > 0 {
		err := b.validateRestoreDBs(vaultFolder, request)
		if err != nil {
			return entity.RestoreResponse{}, err
		}
	}

	if dryRun {
		b.logger.Info("Dry executed successfully")
		return entity.RestoreResponse{
			TaskID:       taskID,
			CreationTime: creationTime,
		}, nil
	}
	job.Vault = filepath.Base(vaultFolder)

	err = b.dbRepo.UpdateJob(ctx, job)
	if err != nil {
		return entity.RestoreResponse{}, fmt.Errorf("failed to update job err: %w", err)
	}

	task := tasks.Task{
		Type:       "restore",
		ProcType:   request.ProcType,
		Vault:      vault,
		DBs:        request.DBs,
		DBMap:      request.ChangeDbNames,
		CustomVars: request.CustomVars,
		External:   external,
		Job:        job,
	}
	b.taskPool.EnqueueTask(task)

	return entity.RestoreResponse{
		TaskID:       taskID,
		CreationTime: creationTime,
	}, nil
}

func (b *BackupDaemon) validateRestoreDBs(vaultFolder string, request entity.RestoreRequest) error {
	dbsFromVault, err := b.executor.GetBackupDBs(vaultFolder)
	if err != nil {
		return fmt.Errorf("failed to get backup dbs err: %w", err)
	}
	dbsFromVaultMap := make(map[string]bool, len(dbsFromVault))
	for _, db := range dbsFromVault {
		dbsFromVaultMap[db] = true
	}
	var wrong []string
	for _, db := range request.DBs {
		if db.SimpleName != "" {
			if !dbsFromVaultMap[db.SimpleName] {
				wrong = append(wrong, db.SimpleName)
			}
		} else if db.Object != nil {
			for k := range db.Object {
				if !dbsFromVaultMap[k] {
					wrong = append(wrong, k)
				}
			}
		}
	}
	if len(wrong) > 0 {
		return fmt.Errorf("sorry, but databases %v do not exist in backup %s", wrong, vaultFolder)
	}
	if len(request.ChangeDbNames) > 0 {
		for old := range request.ChangeDbNames {
			if !dbsFromVaultMap[old] {
				return fmt.Errorf("sorry, but database name %s from dbmap does not exist in backup %s", old, vaultFolder)
			}
		}
	}
	return nil
}

func (b *BackupDaemon) EnqueueEviction(ctx context.Context, _ entity.EvictRequest) error {
	return b.executor.PerformEviction(ctx)
}

// SetIncrementalDaemon makes full backup deletion also delete the incrementals that depend on it.
func (b *BackupDaemon) SetIncrementalDaemon(incremental *BackupDaemon) {
	b.incremental = incremental
}


func (b *BackupDaemon) nextFullTS(ctx context.Context, ts int64) (int64, error) {
	vaults, err := b.storageRepo.List(repo.FULL, "")
	if err != nil && !errors.Is(err, repo.ErrNoVaults) {
		return 0, fmt.Errorf("failed to list full backups: %w", err)
	}
	for _, v := range vaults {
		if v.TimeStamp <= ts {
			continue
		}
		ok, err := b.backupSucceeded(ctx, filepath.Base(v.Folder))
		if err != nil {
			return 0, err
		}
		if ok {
			return v.TimeStamp, nil
		}
	}
	return 0, nil
}

func (b *BackupDaemon) removeDependents(ctx context.Context, fromTS, toTS int64) error {
	vaults, err := b.storageRepo.List(repo.ALL, "")
	if err != nil && !errors.Is(err, repo.ErrNoVaults) {
		return fmt.Errorf("failed to list incremental backups: %w", err)
	}
	var chain []entity.Vault
	for _, v := range vaults {
		if v.TimeStamp <= fromTS || (toTS > 0 && v.TimeStamp >= toTS) {
			continue
		}
		id := filepath.Base(v.Folder)
		if !v.IsEvictable {
			return fmt.Errorf("incremental backup %s is protected: %w", id, ErrVaultLocked)
		}
		job, err := b.dbRepo.SelectEverything(ctx, id)
		if err != nil && !errors.Is(err, repo.ErrNotFound) {
			return fmt.Errorf("failed to check incremental backup %s: %w", id, err)
		}
		if job.Status == "Queued" || job.Status == "Processing" {
			return fmt.Errorf("incremental backup %s is active: %w", id, ErrVaultLocked)
		}
		chain = append(chain, v)
	}
	// An incremental can only be deleted after the newer incrementals based on it.
	sort.Slice(chain, func(i, j int) bool {
		return chain[i].TimeStamp > chain[j].TimeStamp
	})
	for _, v := range chain {
		if err := b.EvictVault(ctx, v); err != nil {
			return fmt.Errorf("failed to remove incremental backup %s: %w", filepath.Base(v.Folder), err)
		}
	}
	return nil
}

func (b *BackupDaemon) RemoveBackup(ctx context.Context, request entity.EvictByVaultRequest) error {
	vaultObject := b.storageRepo.GetVault(request.Vault, false, "", "", false)
	if vaultObject.Folder == "" {
		return fmt.Errorf("backup vault %s not found in storage: %w", request.Vault, ErrVaultNotFound)
	}
	return b.EvictVault(ctx, vaultObject)
}

// EvictVault is shared by explicit deletion and policy-based retention.
func (b *BackupDaemon) EvictVault(ctx context.Context, vaultObject entity.Vault) error {
	id := filepath.Base(vaultObject.Folder)
	if vaultObject.IsLocked {
		return fmt.Errorf("backup vault %s is locked: %w", id, ErrVaultLocked)
	}
	if b.incremental != nil && !vaultObject.IsGranular {
		succeeded, err := b.backupSucceeded(ctx, id)
		if err != nil {
			return err
		}
		if succeeded {
			nextTS, err := b.nextFullTS(ctx, vaultObject.TimeStamp)
			if err != nil {
				return err
			}
			b.incremental.chainMu.Lock()
			defer b.incremental.chainMu.Unlock()
			if err := b.incremental.removeDependents(ctx, vaultObject.TimeStamp, nextTS); err != nil {
				return err
			}
		}
	}

	if b.s3Enable {
		// Legacy S3 mode: the S3 key prefix is the vault folder path.
		s3Prefix := strings.TrimLeft(filepath.ToSlash(vaultObject.Folder), "/")
		if err := b.s3Client.DeletePrefix(ctx, s3Prefix); err != nil {
			return fmt.Errorf("failed to delete backup from s3 prefix=%s err: %w", s3Prefix, err)
		}
	}
	if err := b.executor.ExecuteEvictCmd(vaultObject.Folder); err != nil {
		return fmt.Errorf("failed to evict backup from executor err: %w", err)
	}
	if err := b.storageRepo.Evict(vaultObject.Folder); err != nil {
		return fmt.Errorf("failed to evict backup err: %w", err)
	}
	if err := b.dbRepo.RemoveVault(ctx, id); err != nil && !errors.Is(err, repo.ErrNoVaults) {
		return fmt.Errorf("failed to remove backup from database err: %w", err)
	}

	return nil
}

func (b *BackupDaemon) RemoveBackupV2(ctx context.Context, request entity.EvictByVaultV2Request) error {
	backupID := strings.TrimSpace(request.Vault)
	if backupID == "" {
		return fmt.Errorf("vault is required")
	}

	job, err := b.dbRepo.SelectEverything(ctx, backupID)
	if err != nil {
		return err
	}

	blob := request.BlobPath
	if blob == "" {
		blob = job.BlobPath
	}

	if blob != "" {
		s3c, err := b.resolveS3Client(job.StorageName)
		if err != nil {
			return fmt.Errorf("failed to resolve s3 client for storage %q: %w", job.StorageName, err)
		}
		prefix := path.Join(blob, backupID)
		if err := s3c.DeletePrefix(ctx, prefix); err != nil {
			return fmt.Errorf("failed to delete from s3 prefix=%s: %w", prefix, err)
		}
	}

	vaultObj := b.storageRepo.GetVault(backupID, false, "", blob, false)
	if vaultObj.Folder != "" {
		if vaultObj.IsLocked {
			return fmt.Errorf("backup vault %s is locked", backupID)
		}
		if err := b.executor.ExecuteEvictCmd(vaultObj.Folder); err != nil {
			return fmt.Errorf("failed to evict backup from executor: %w", err)
		}
		if err := b.storageRepo.Evict(vaultObj.Folder); err != nil {
			return fmt.Errorf("failed to evict backup %s from storage: %w", vaultObj.Folder, err)
		}
	}

	if err = b.dbRepo.RemoveVault(ctx, backupID); err != nil && !errors.Is(err, repo.ErrNoVaults) {
		return fmt.Errorf("failed to remove backup %s from database: %w", backupID, err)
	}

	return nil
}

func (b *BackupDaemon) RemoveRestoreV2(ctx context.Context, request entity.EvictByVaultV2Request) error {
	backupID := strings.TrimSpace(request.Vault)
	if backupID == "" {
		return fmt.Errorf("vault is required")
	}

	job, err := b.dbRepo.SelectEverything(ctx, request.TaskID)
	if err != nil {
		return err
	}

	blob := request.BlobPath
	if blob == "" {
		blob = job.BlobPath
	}

	if blob != "" {
		s3c, err := b.resolveS3Client(job.StorageName)
		if err != nil {
			return fmt.Errorf("failed to resolve s3 client for storage %q: %w", job.StorageName, err)
		}
		prefix := path.Join(blob, backupID, "restore_logs", request.TaskID)
		if err = s3c.DeletePrefix(ctx, prefix); err != nil {
			return fmt.Errorf("failed to delete from s3 prefix=%s: %w", prefix, err)
		}
	}

	vaultObj := b.storageRepo.GetVault(backupID, false, "", blob, false)
	filePath := filepath.Join(vaultObj.Folder, "restore_logs", request.TaskID)
	if vaultObj.Folder != "" {
		if vaultObj.IsLocked {
			return fmt.Errorf("backup vault %s is locked", backupID)
		}
		if err := b.storageRepo.Evict(filePath); err != nil {
			return fmt.Errorf("failed to evict restore logs %s from storage: %w", filePath, err)
		}
	}

	if err := b.dbRepo.RemoveJob(ctx, request.TaskID); err != nil {
		return fmt.Errorf("failed to remove restore %s from database: %w", request.TaskID, err)
	}

	return nil
}

func (b *BackupDaemon) GetJobStatus(ctx context.Context, request entity.JobStatusRequest) (entity.JobStatusResponse, error) {
	job, err := b.dbRepo.SelectEverything(ctx, request.TaskID)
	if err != nil {
		if errors.Is(err, repo.ErrNotFound) {
			return entity.JobStatusResponse{
				StatusCode: http.StatusNotFound,
			}, nil
		}
		return entity.JobStatusResponse{}, fmt.Errorf("failed to select job err: %w", err)
	}
	var dbs []string
	if strings.TrimSpace(job.Databases) != "" {
		_ = json.Unmarshal([]byte(job.Databases), &dbs)
	}
	var restoreDBs []entity.RestoreDBMap
	if strings.TrimSpace(job.RestoreDatabases) != "" {
		if err = json.Unmarshal([]byte(job.RestoreDatabases), &restoreDBs); err != nil {
			b.logger.Errorf("Failed to unmarshal RestoreDatabases for job %s: %v", job.TaskID, err)
			return entity.JobStatusResponse{}, fmt.Errorf("failed to unmarshal RestoreDatabases: %w", err)
		}
	}
	response := entity.JobStatusResponse{
		TaskID:           job.TaskID,
		Status:           job.Status,
		Vault:            job.Vault,
		Error:            job.Err,
		Type:             job.Type,
		StorageName:      job.StorageName,
		BlobPath:         job.BlobPath,
		Databases:        dbs,
		CreationTime:     job.CreationTime,
		CompletionTime:   job.CompletionTime,
		RestoreDatabases: restoreDBs,
	}
	switch job.Status {
	case "Successful":
		response.StatusCode = http.StatusOK
	case "Failed":
		response.StatusCode = http.StatusInternalServerError
	default:
		response.StatusCode = http.StatusPartialContent
	}
	return response, nil
}

func (b *BackupDaemon) CreateS3PresignedURL(ctx context.Context, request entity.S3PresignedURLRequest) (entity.S3PresignedURLResponse, error) {
	vault := b.storageRepo.GetVault(request.BackupID, false, "", "", false)
	if vault.Folder == "" {
		return entity.S3PresignedURLResponse{}, fmt.Errorf("backup vault %s not found in storage", request.BackupID)
	}

	if !b.s3Enable {
		return entity.S3PresignedURLResponse{}, fmt.Errorf("s3 storage is not enabled")
	}

	// Legacy S3 mode: the S3 key prefix is the vault folder path.
	s3Path := strings.TrimLeft(filepath.ToSlash(vault.Folder), "/")

	extensions := []string{".zip", ".tar", ".gz"}
	files, err := b.s3Client.ListFiles(ctx, s3Path)
	if err != nil {
		return entity.S3PresignedURLResponse{}, fmt.Errorf("failed to list files from s3 err: %w", err)
	}
	var urls []string
	for _, file := range files {
		for _, extension := range extensions {
			if strings.HasSuffix(file, extension) {
				url, err := b.s3Client.CreatePresignedUrl(ctx, file, request.Expiration)
				if err != nil {
					return entity.S3PresignedURLResponse{}, fmt.Errorf("failed to create presigned url err: %w", err)
				}
				urls = append(urls, url)
				break
			}
		}
	}
	return entity.S3PresignedURLResponse{Urls: urls}, nil
}

func (b *BackupDaemon) Find(ctx context.Context, request entity.FindRequest) (map[string]interface{}, error) {
	return b.GetBackupStats(ctx, "", request.TimeStamp, "", request.ProcType)
}

func (b *BackupDaemon) GetHealth(ctx context.Context, procType string) (entity.HealthResponse, error) {
	resp := entity.HealthResponse{
		Status:          "UP",
		BackupQueueSize: b.GetQueueSize(),
	}

	vaults, err := b.storageRepo.List(repo.ALL, "")
	if err != nil {
		return resp, nil
	}

	info := entity.StorageInfo{
		DumpCount: len(vaults),
	}

	if !b.s3Enable {
		storageRoot := b.storageRepo.GetRoot()
		info.TotalSpace, info.FreeSpace, info.Size, info.TotalInodes, info.FreeInodes, info.UsedInodes = utils.GetDiskUsage(storageRoot)
	}

	if len(vaults) > 0 {
		last := vaults[len(vaults)-1]
		var metrics map[string]interface{}
		metrics, err = b.storageRepo.LoadMetrics(last)
		if err != nil {
			b.logger.Debugf("load metrics failed with error %v", err)
		}
		info.Last = entity.BackupInfo{
			ID:        b.storageRepo.GetName(last.Folder),
			Failed:    last.IsFailed,
			Locked:    last.IsLocked,
			Sharded:   last.IsSharded,
			TimeStamp: last.TimeStamp,
			Metrics: entity.BackupMetrics{
				ExitCode:  b.convertInterfaceToInt(metrics["exit_code"]),
				SpentTime: b.convertInterfaceToInt(metrics["spent_time"]),
				Size:      b.convertInterfaceToInt(metrics["size"]),
			},
		}

		// Find the latest successful backup
		for i := len(vaults) - 1; i >= 0; i-- {
			if vaults[i].IsFailed {
				continue
			}

			successful := vaults[i]

			successfulMetrics, err := b.storageRepo.LoadMetrics(successful)
			if err != nil {
				b.logger.Debugf("load metrics for last successful backup failed with error %v", err)
				break
			}

			info.LastSuccessful = entity.BackupInfo{
				ID:        b.storageRepo.GetName(successful.Folder),
				Failed:    successful.IsFailed,
				Locked:    successful.IsLocked,
				Sharded:   successful.IsSharded,
				TimeStamp: successful.TimeStamp,
				Metrics: entity.BackupMetrics{
					ExitCode:  b.convertInterfaceToInt(successfulMetrics["exit_code"]),
					SpentTime: b.convertInterfaceToInt(successfulMetrics["spent_time"]),
					Size:      b.convertInterfaceToInt(successfulMetrics["size"]),
				},
			}

			break
		}

		// Match Python: if last backup failed → status is "Warning"
		if last.IsFailed {
			resp.Status = "Warning"
		}
	}

	resp.Storage = info
	return resp, nil
}

// Ready performs a lightweight readiness check verifying the storage backend
// (local FS or S3) is reachable, without scanning vaults.
func (b *BackupDaemon) Ready(ctx context.Context) error {
	return b.storageRepo.Health()
}

func (b *BackupDaemon) GetQueueSize() int {
	return b.taskPool.QueueSize()
}

func (b *BackupDaemon) UpdateEvictionPolicy(_ context.Context, request entity.EvictionPolicyRequest) error {
	if request.FullEvictionPolicy == "" {
		return fmt.Errorf("fullEvictionPolicy is required")
	}
	return b.executor.SetEvictionPolicy(request.FullEvictionPolicy, "")
}

func (b *BackupDaemon) TerminateBackup(_ context.Context, request entity.TerminateRequest) error {
	vault := b.storageRepo.GetVault(request.BackupID, false, request.ExternalBackupPath, "", false)
	if vault.Folder == "" {
		return ErrVaultNotFound
	}
	if !vault.IsLocked {
		return fmt.Errorf("backup %s is not running (not locked): %w", request.BackupID, ErrBackupNotRunning)
	}
	return nil
}

func (b *BackupDaemon) DownloadBackup(ctx context.Context, backupID string) (string, func(), error) {
	noop := func() {}
	vault := b.storageRepo.GetVault(backupID, false, "", "", false)
	if vault.Folder == "" {
		return "", noop, ErrVaultNotFound
	}

	// Best-effort lookup: get blob_path and storageName from job metadata.
	job, _ := b.dbRepo.SelectEverything(ctx, backupID)

	needsS3Download := b.s3Enable || job.BlobPath != ""
	if !needsS3Download {
		return vault.Folder, noop, nil
	}

	var s3Prefix string
	if job.BlobPath != "" {
		s3Prefix = path.Join(job.BlobPath, backupID)
	} else {
		// Legacy S3 mode: key was uploaded as the stripped vault folder path.
		s3Prefix = strings.TrimLeft(filepath.ToSlash(vault.Folder), "/")
	}

	tmpDir, err := os.MkdirTemp("", "backup-download-*")
	if err != nil {
		return "", noop, fmt.Errorf("failed to create temp dir: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	s3c, err := b.resolveS3Client(job.StorageName)
	if err != nil {
		cleanup()
		return "", noop, fmt.Errorf("failed to resolve s3 client: %w", err)
	}

	if err := s3c.DownloadFolder(ctx, s3Prefix, tmpDir); err != nil {
		cleanup()
		return "", noop, fmt.Errorf("failed to download backup from s3: %w", err)
	}

	return tmpDir, cleanup, nil
}

func getBackupAction(procType string) string {
	if procType == INCREMENTAL {
		return INCREMENTALBACKUP
	}
	return COMMONBACKUP
}

func getRestoreAction(procType string) string {
	if procType == INCREMENTAL {
		return INCREMENTALRESTORE
	}
	return COMMONRESTORE
}

// nolint
func (b *BackupDaemon) convertInterfaceToInt(v interface{}) int {
	if v == nil {
		return 0
	}
	switch val := v.(type) {
	case float64:
		return int(val)
	case float32:
		return int(val)
	case int:
		return val
	case int64:
		return int(val)
	case int32:
		return int(val)
	case string:
		n, err := strconv.Atoi(val)
		if err != nil {
			return 0
		}
		return n
	default:
		return 0
	}
}

// nolint
func (b *BackupDaemon) convertInterfaceToFloat(v interface{}) float64 {
	if v == nil {
		return 0
	}
	switch val := v.(type) {
	case float64:
		return val
	case float32:
		return float64(val)
	case int:
		return float64(val)
	case int64:
		return float64(val)
	case string:
		f, err := strconv.ParseFloat(val, 64)
		if err != nil {
			return 0
		}
		return f
	default:
		return 0
	}
}

// nolint
func (b *BackupDaemon) convertInterfaceToBool(v interface{}) bool {
	if v == nil {
		return false
	}
	switch val := v.(type) {
	case bool:
		return val
	case float64:
		return val != 0
	case int:
		return val != 0
	case string:
		b, err := strconv.ParseBool(val)
		if err != nil {
			return false
		}
		return b
	default:
		return false
	}
}

// nolint
func (b *BackupDaemon) convertInterfaceToStr(v interface{}) string {
	if v == nil {
		return ""
	}
	switch val := v.(type) {
	case string:
		return val
	case float64:
		return strconv.FormatFloat(val, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(val)
	case int:
		return strconv.Itoa(val)
	case int64:
		return strconv.FormatInt(val, 10)
	default:
		return fmt.Sprintf("%v", v) // fallback для неизвестных типов
	}
}

func contains(list []string, item string) bool {
	for _, v := range list {
		if v == item {
			return true
		}
	}
	return false
}

func GetTimeCreationNow() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}
