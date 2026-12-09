/*
Copyright 2025 The OpenCIDN Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"errors"

	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	"github.com/wzshiming/sss"
)

type ControllerManager struct {
	bearerController  *BearerController
	blobController    *BlobController
	releaseController *ReleaseController
	chunkScheduler    *ChunkSchedulerController

	sharedInformerFactory externalversions.SharedInformerFactory
}

func NewControllerManager(handlerName string, client *versioned.Clientset, s3 map[string]*sss.SSS, users []utils.UserValue) (*ControllerManager, error) {
	sharedInformerFactory := externalversions.NewSharedInformerFactory(client, 0)
	blobController := NewBlobController(
		handlerName,
		s3,
		client,
		sharedInformerFactory,
	)

	releaseController := NewReleaseController(
		handlerName,
		client,
		sharedInformerFactory,
	)

	bearerController := NewBearerController(
		handlerName,
		client,
		sharedInformerFactory,
		users,
	)

	chunkScheduler := NewChunkSchedulerController(
		handlerName,
		client,
		sharedInformerFactory,
	)

	return &ControllerManager{
		chunkScheduler:        chunkScheduler,
		blobController:        blobController,
		releaseController:     releaseController,
		bearerController:      bearerController,
		sharedInformerFactory: sharedInformerFactory,
	}, nil
}

// Shutdown shuts every controller down, even after one fails, as each hands back
// what it holds.
func (c *ControllerManager) Shutdown(ctx context.Context) error {
	return errors.Join(
		c.chunkScheduler.Shutdown(ctx),
		c.bearerController.Shutdown(ctx),
		c.blobController.Shutdown(ctx),
	)
}

func (c *ControllerManager) Start(ctx context.Context) error {
	err := c.blobController.Start(ctx)
	if err != nil {
		return err
	}

	err = c.releaseController.Start(ctx)
	if err != nil {
		return err
	}

	err = c.bearerController.Start(ctx)
	if err != nil {
		return err
	}

	err = c.chunkScheduler.Start(ctx)
	if err != nil {
		return err
	}

	c.sharedInformerFactory.Start(make(<-chan struct{}))
	return nil
}
