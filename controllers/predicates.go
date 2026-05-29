package controllers

import (
	"reflect"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

func predicateResourceChange() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return true
			}

			oldAnn := e.ObjectOld.GetAnnotations()
			newAnn := e.ObjectNew.GetAnnotations()
			if !reflect.DeepEqual(oldAnn, newAnn) {
				return true
			}

			oldObj, okOld := e.ObjectOld.(runtime.Object)
			newObj, okNew := e.ObjectNew.(runtime.Object)
			if okOld && okNew {
				oldAccessor, _ := runtime.Accessor(oldObj)
				newAccessor, _ := runtime.Accessor(newObj)
				if oldAccessor != nil && newAccessor != nil {
					if !reflect.DeepEqual(oldAccessor.GetResourceVersion(), newAccessor.GetResourceVersion()) {
						return true
					}
				}
			}

			return e.ObjectNew.GetResourceVersion() != e.ObjectOld.GetResourceVersion()
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return !e.DeleteStateUnknown
		},
		CreateFunc: func(e event.CreateEvent) bool {
			return true
		},
		GenericFunc: func(e event.GenericEvent) bool {
			return true
		},
	}
}
