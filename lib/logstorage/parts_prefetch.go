package logstorage

import (
	"sync"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/bytesutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/objectstorage"
)

const (
	maxPrefetchFileSize = 16 * 1024 * 1024
	prefetchAheadParts  = 16
	prefetchReadSize    = 256 * 1024
)

var prefetchConcurrencyCh = make(chan struct{}, 64)

var prefetchBufPool bytesutil.ByteBufferPool

type prefetchFile struct {
	path string
	size int64
}

// forEachPartWithPrefetch calls f for every part in pws, while prefetching files of the next parts ahead of the current one.
func forEachPartWithPrefetch(pws []*partWrapper, filter filter, f func(pw *partWrapper)) {
	if len(pws) == 0 || !pws[0].p.pt.isRemote {
		for _, pw := range pws {
			f(pw)
		}
		return
	}

	fields, allFields := getFilterFields(filter)
	objFS := pws[0].p.pt.s.objFS
	stopCh := make(chan struct{})
	defer close(stopCh)

	slots := make(chan struct{}, prefetchAheadParts)
	go func() {
		for _, pw := range pws {
			select {
			case slots <- struct{}{}:
			case <-stopCh:
				return
			}
			prefetchPartFiles(objFS, pw.p.getFilesToPrefetch(fields, allFields), stopCh)
		}
	}()

	for _, pw := range pws {
		f(pw)
		select {
		case <-slots:
		default:
		}
	}
}

func prefetchPartFiles(objFS objectstorage.FS, files []prefetchFile, stopCh <-chan struct{}) {
	var wg sync.WaitGroup
	for _, f := range files {
		select {
		case prefetchConcurrencyCh <- struct{}{}:
		case <-stopCh:
			wg.Wait()
			return
		}
		wg.Go(func() {
			bb := prefetchBufPool.Get()
			defer func() {
				prefetchBufPool.Put(bb)
				<-prefetchConcurrencyCh
			}()
			bb.B = bytesutil.ResizeNoCopyNoOverallocate(bb.B, prefetchReadSize)
			buf := bb.B
			for off := int64(0); off < f.size; off += int64(len(buf)) {
				select {
				case <-stopCh:
					return
				default:
				}
				n := min(int64(len(buf)), f.size-off)
				if _, err := objFS.ReadRange(f.path, buf[:n], off); err != nil {
					return
				}
			}
		})
	}
	wg.Wait()
}
