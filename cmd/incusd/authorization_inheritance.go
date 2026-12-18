package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	dbCluster "github.com/lxc/incus/v7/internal/server/db/cluster"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/shared/api"
)

// inheritanceChecker loads the given projects and returns whether any of them reads a default project object.
func (d *Daemon) inheritanceChecker(ctx context.Context, projectNames []string) (func(auth.Object) bool, error) {
	if len(projectNames) == 0 {
		return func(auth.Object) bool { return false }, nil
	}

	if d.db == nil || d.db.Cluster == nil {
		return nil, errors.New("The cluster database isn't available")
	}

	filters := make([]dbCluster.ProjectFilter, 0, len(projectNames))
	for _, projectName := range projectNames {
		filters = append(filters, dbCluster.ProjectFilter{Name: &projectName})
	}

	var projects []*api.Project
	err := d.db.Cluster.Transaction(ctx, func(ctx context.Context, tx *db.ClusterTx) error {
		dbProjects, err := dbCluster.GetProjects(ctx, tx.Tx(), filters...)
		if err != nil {
			return err
		}

		projects = make([]*api.Project, 0, len(dbProjects))
		for _, dbProject := range dbProjects {
			p, err := dbProject.ToAPI(ctx, tx.Tx())
			if err != nil {
				return err
			}

			projects = append(projects, p)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("Failed loading projects: %w", err)
	}

	return func(object auth.Object) bool {
		for _, p := range projects {
			if project.InheritsFromDefault(p, object) {
				return true
			}
		}

		return false
	}, nil
}

// authorizationContext adds an inheritance memo to the context of a request authenticated by a TLS certificate.
func authorizationContext(ctx context.Context, protocol string, forwardedProtocol string) context.Context {
	if protocol == api.AuthenticationMethodTLS || (protocol == "cluster" && forwardedProtocol == api.AuthenticationMethodTLS) {
		return auth.WithInheritanceMemo(ctx)
	}

	return ctx
}
