package controller

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/db"
	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/entity"
	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/repo"
	"github.com/Netcracker/qubership-backup-daemon-go/backup-daemon/app/tasks"
	"go.uber.org/zap"
)

func TestFullBackupDeletion(t *testing.T) {
	for _, tc := range []struct {
		mode, marker, status string
		blocked              bool
	}{
		{"manual", "", "Successful", false},
		{"retention", "", "Successful", false},
		{"latest", "", "Successful", false},
		{"protected", ".evictlock", "Successful", true},
		{"queued", "", "Queued", true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			conn, err := db.NewConnection(filepath.Join(root, "jobs.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			jobs := repo.NewDBRepo(conn)
			log := zap.NewNop().Sugar()
			full := repo.NewStorageRepo(filepath.Join(root, "full"), "", "", false)
			inc := repo.NewStorageRepo(filepath.Join(root, "inc"), "", "", false)
			fullExec, err := tasks.NewExecutor("", "", "", "", nil, "", "", full, jobs, "1/delete", "", log, "", "")
			if err != nil {
				t.Fatal(err)
			}
			daemon := NewBackupDaemon(full, jobs, nil, nil, fullExec, false, log)
			daemon.SetIncrementalDaemon(NewIncrementalBackupDaemon(inc, full, jobs, nil, nil, fullExec, false, log))
			fullExec.SetVaultRemover(daemon.EvictVault)

			const first, next = "20250101T000000", "20250103T000000"
			vaults := []struct {
				id, status string
				store      repo.StorageRepository
				keep       bool
			}{
				{"20241231T010000", "Successful", inc, true},
				{first, "Successful", full, tc.blocked},
				{"20250101T010000", tc.status, inc, tc.blocked},
				{"20250102T010000", "Successful", inc, tc.blocked},
				{next, "Successful", full, true},
				{"20250103T010000", "Successful", inc, tc.mode != "latest"},
			}
			for _, v := range vaults {
				if v.id == next && tc.mode == "latest" {
					continue
				}
				if _, err := v.store.OpenVault(v.id, true, false, false, false, "", "", ""); err != nil {
					t.Fatal(err)
				}
				if err := jobs.UpdateJob(ctx, entity.Job{TaskID: v.id, Vault: v.id, Status: v.status}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.marker != "" {
				if err := os.WriteFile(filepath.Join(inc.GetRoot(), "20250101T010000", tc.marker), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			if tc.mode == "retention" {
				err = fullExec.PerformEviction(ctx)
			} else {
				err = daemon.RemoveBackup(ctx, entity.EvictByVaultRequest{Vault: first})
			}
			if (tc.blocked && !errors.Is(err, ErrVaultLocked)) || (!tc.blocked && err != nil) {
				t.Fatalf("unexpected deletion result: %v", err)
			}
			for _, v := range vaults {
				if v.id == next && tc.mode == "latest" {
					continue
				}
				_, statErr := os.Stat(filepath.Join(v.store.GetRoot(), v.id))
				if v.keep && statErr != nil {
					t.Errorf("expected %s to remain: %v", v.id, statErr)
				}
				if !v.keep && !os.IsNotExist(statErr) {
					t.Errorf("expected %s to be removed: %v", v.id, statErr)
				}
			}
		})
	}
}
