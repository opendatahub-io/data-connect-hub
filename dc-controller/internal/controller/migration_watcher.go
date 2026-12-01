package controller

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

func dataConnectServiceDeleting(ctx context.Context, reader client.Reader) (bool, error) {
	selection, err := selectDataConnectService(ctx, reader)
	if err != nil {
		return false, err
	}
	return selection.Service != nil && !selection.Service.DeletionTimestamp.IsZero(), nil
}
