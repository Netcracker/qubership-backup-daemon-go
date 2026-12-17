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
			t.Cleanup(func() { _ = conn.Close() })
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

func TestFullBackupDeletion_RemovesNewestIncrementalFirst(t *testing.T) {
	for _, mode := range []string{"manual", "retention"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			conn, err := db.NewConnection(filepath.Join(root, "jobs.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			jobs := repo.NewDBRepo(conn)
			log := zap.NewNop().Sugar()

			evictLog := filepath.Join(root, "evict.log")
			script := filepath.Join(root, "evict.sh")
			if err := os.WriteFile(script, []byte("#!/bin/sh\nbasename \"$1\" >> "+evictLog+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}

			full := repo.NewStorageRepo(filepath.Join(root, "full"), "", "", false)
			inc := repo.NewStorageRepo(filepath.Join(root, "inc"), "", "", false)
			evictCmd := script + " {{.data_folder}}"
			fullExec, err := tasks.NewExecutor(evictCmd, "", "", "", nil, "", "", full, jobs, "1/delete", "", log, "", "")
			if err != nil {
				t.Fatal(err)
			}
			incExec, err := tasks.NewExecutor(evictCmd, "", "", "", nil, "", "", inc, jobs, "", "", log, "", "")
			if err != nil {
				t.Fatal(err)
			}
			daemon := NewBackupDaemon(full, jobs, nil, nil, fullExec, false, log)
			daemon.SetIncrementalDaemon(NewIncrementalBackupDaemon(inc, full, jobs, nil, nil, incExec, false, log))
			fullExec.SetVaultRemover(daemon.EvictVault)

			vaults := []struct {
				id    string
				store repo.StorageRepository
			}{
				{"20250101T000000", full},
				{"20250101T010000", inc},
				{"20250101T020000", inc},
				{"20250101T030000", inc},
				{"20250102T000000", full},
			}
			for _, v := range vaults {
				if _, err := v.store.OpenVault(v.id, true, false, false, false, "", "", ""); err != nil {
					t.Fatal(err)
				}
				if err := jobs.UpdateJob(ctx, entity.Job{TaskID: v.id, Vault: v.id, Status: "Successful"}); err != nil {
					t.Fatal(err)
				}
			}

			if mode == "retention" {
				err = fullExec.PerformEviction(ctx)
			} else {
				err = daemon.RemoveBackup(ctx, entity.EvictByVaultRequest{Vault: "20250101T000000"})
			}
			if err != nil {
				t.Fatal(err)
			}

			got, err := os.ReadFile(evictLog)
			if err != nil {
				t.Fatal(err)
			}
			want := "20250101T030000\n20250101T020000\n20250101T010000\n20250101T000000\n"
			if string(got) != want {
				t.Fatalf("unexpected deletion order:\n%s\nwant:\n%s", got, want)
			}
		})
	}
}

func TestFullBackupDeletion_UnsuccessfulFullIsNotABoundary(t *testing.T) {
	const (
		before = "20241231T010000"
		f1     = "20250101T000000"
		i1     = "20250101T010000"
		f2     = "20250102T000000"
		i2     = "20250102T010000"
		f3     = "20250103T000000"
		i3     = "20250103T010000"
	)
	for _, tc := range []struct {
		name, boundaryStatus, deleteID string
		removed                        []string
	}{
		{
			name:           "failed full does not split the chain",
			boundaryStatus: "Failed",
			deleteID:       f1,
			removed:        []string{f1, i1, i2},
		},
		{
			name:           "queued full does not split the chain",
			boundaryStatus: "Queued",
			deleteID:       f1,
			removed:        []string{f1, i1, i2},
		},
		{
			name:           "deleting a failed full leaves incrementals",
			boundaryStatus: "Failed",
			deleteID:       f2,
			removed:        []string{f2},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			conn, err := db.NewConnection(filepath.Join(root, "jobs.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = conn.Close() })
			jobs := repo.NewDBRepo(conn)
			log := zap.NewNop().Sugar()
			full := repo.NewStorageRepo(filepath.Join(root, "full"), "", "", false)
			inc := repo.NewStorageRepo(filepath.Join(root, "inc"), "", "", false)
			fullExec, err := tasks.NewExecutor("", "", "", "", nil, "", "", full, jobs, "", "", log, "", "")
			if err != nil {
				t.Fatal(err)
			}
			daemon := NewBackupDaemon(full, jobs, nil, nil, fullExec, false, log)
			daemon.SetIncrementalDaemon(NewIncrementalBackupDaemon(inc, full, jobs, nil, nil, fullExec, false, log))

			vaults := []struct {
				id, status string
				store      repo.StorageRepository
			}{
				{before, "Successful", inc},
				{f1, "Successful", full},
				{i1, "Successful", inc},
				{f2, tc.boundaryStatus, full},
				{i2, "Successful", inc},
				{f3, "Successful", full},
				{i3, "Successful", inc},
			}
			for _, v := range vaults {
				if _, err := v.store.OpenVault(v.id, true, false, false, false, "", "", ""); err != nil {
					t.Fatal(err)
				}
				if err := jobs.UpdateJob(ctx, entity.Job{TaskID: v.id, Vault: v.id, Status: v.status}); err != nil {
					t.Fatal(err)
				}
			}

			if err := daemon.RemoveBackup(ctx, entity.EvictByVaultRequest{Vault: tc.deleteID}); err != nil {
				t.Fatal(err)
			}
			removed := make(map[string]bool, len(tc.removed))
			for _, id := range tc.removed {
				removed[id] = true
			}
			for _, v := range vaults {
				_, statErr := os.Stat(filepath.Join(v.store.GetRoot(), v.id))
				if removed[v.id] {
					if !os.IsNotExist(statErr) {
						t.Errorf("expected %s to be removed: %v", v.id, statErr)
					}
					continue
				}
				if statErr != nil {
					t.Errorf("expected %s to remain: %v", v.id, statErr)
				}
			}
		})
	}
}
