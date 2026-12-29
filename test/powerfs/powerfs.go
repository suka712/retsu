//go:build linux

// Package powerfs is a file system in memory for finding out what a program has on
// disk when the power goes. Killing a process does not tell, as the kernel goes on to
// write what it was given.
//
// It promises what POSIX does and no more. What was written to a file may be lost, in
// whole or in part, until the file is synced. A file that was created, renamed or
// removed may turn out not to have been until its directory is synced: syncing the
// file does not help, though with most file systems it would. Within a directory such
// changes are lost in reverse order.
package powerfs

import (
	"context"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const (
	pageSize   = 4096
	sectorSize = 512 // which a disk writes in full or not at all
)

// Disk is a file system that can lose power.
type Disk struct {
	mu      sync.Mutex
	left    int // changes until the power goes
	lastIno uint64
	root    *inode
	server  *fuse.Server
	dir     string
}

// inode is a file or directory, as programs see it and as it is on disk.
type inode struct {
	id        uint64
	mode      uint32
	now, disk content
}

type content struct {
	names   map[string]*inode // of a directory
	changes []change          // to names, yet to reach the disk, oldest first

	size  int64
	pages map[int64]*[pageSize]byte // never changed once there
	dirty map[int64]bool            // pages that are not the same on disk
}

// change says what names now stand for, which is nothing if the inode is nil. All of
// it reaches the disk at once.
type change map[string]*inode

// Mount makes an empty disk available at dir.
func Mount(dir string) (*Disk, error) {
	d := &Disk{dir: dir, left: math.MaxInt}
	d.root = d.newInode(syscall.S_IFDIR | 0o700)
	return d, d.mount()
}

func (d *Disk) mount() error {
	var err error
	// Without caching of names or attributes, a remount shows what is there now.
	d.server, err = fs.Mount(d.dir, &node{d: d, i: d.root}, &fs.Options{MountOptions: fuse.MountOptions{FsName: "powerfs", Name: "powerfs"}})
	return err
}

// Unmount retries for a while, as a process that is gone may take a moment to let go
// of its files, and others such as a file indexer may be having a look.
func (d *Disk) Unmount() error {
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if err := d.server.Unmount(); err == nil || time.Now().After(deadline) {
			return err
		}
	}
}

// Cut turns the power off. From then on nothing can be written or synced. Reading goes
// on, as the program would be gone by now, and one that maps files into memory would
// crash instead of getting an error.
func (d *Disk) Cut() { d.CutAfter(0) }

// CutAfter turns the power off after n more writes, syncs or other changes.
func (d *Disk) CutAfter(n int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.left = n
}

// Off says whether the power is off.
func (d *Disk) Off() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.left == 0
}

// Restore turns the power back on, with only what had reached the disk. That is
// everything that was synced, and at random some of what was not. No process may have
// a file open.
func (d *Disk) Restore(r *rand.Rand) error {
	if err := d.Unmount(); err != nil {
		return err
	}
	d.mu.Lock()
	// How far the kernel had got differs from one time to the next.
	d.root.lose(r, []float64{0, 0.5, 1}[r.IntN(3)])
	d.left = math.MaxInt
	d.mu.Unlock()
	return d.mount()
}

func (c change) apply(names map[string]*inode) {
	for name, is := range c {
		if is == nil {
			delete(names, name)
		} else {
			names[name] = is
		}
	}
}

// lose goes back to what is on disk, but for some of what was still to be written.
func (i *inode) lose(r *rand.Rand, written float64) {
	if i.disk.names != nil {
		for _, c := range i.now.changes[:r.IntN(len(i.now.changes)+1)] {
			c.apply(i.disk.names)
		}
		i.now = content{names: map[string]*inode{}}
		for _, name := range slices.Sorted(maps.Keys(i.disk.names)) {
			i.now.names[name] = i.disk.names[name]
			i.disk.names[name].lose(r, written)
		}
		return
	}
	size := i.disk.size
	if r.Float64() < written {
		size = i.now.size
	}
	for _, at := range slices.Sorted(maps.Keys(i.now.dirty)) {
		p, old := i.now.pages[at], i.disk.pages[at]
		if p == nil || r.Float64() >= written {
			continue
		}
		if r.IntN(4) == 0 { // only some of its sectors
			torn := new([pageSize]byte)
			if old != nil {
				*torn = *old
			}
			for s := 0; s < pageSize; s += sectorSize {
				if r.IntN(2) == 0 {
					copy(torn[s:s+sectorSize], p[s:])
				}
			}
			p = torn
		}
		i.disk.pages[at] = p
	}
	i.disk.size = math.MaxInt64
	i.disk.truncate(size)
	i.now = content{size: size, pages: maps.Clone(i.disk.pages), dirty: map[int64]bool{}}
}

func (i *inode) sync() {
	if i.now.names != nil {
		for _, c := range i.now.changes {
			c.apply(i.disk.names)
		}
		i.now.changes = nil
		return
	}
	i.disk.size = i.now.size
	for at := range i.now.dirty {
		if p := i.now.pages[at]; p != nil {
			i.disk.pages[at] = p
		} else {
			delete(i.disk.pages, at)
		}
	}
	clear(i.now.dirty)
}

func (d *Disk) newInode(mode uint32) *inode {
	d.lastIno++
	i := &inode{id: d.lastIno, mode: mode}
	if mode&syscall.S_IFDIR != 0 {
		i.now.names, i.disk.names = map[string]*inode{}, map[string]*inode{}
	} else {
		i.now = content{pages: map[int64]*[pageSize]byte{}, dirty: map[int64]bool{}}
		i.disk = content{pages: map[int64]*[pageSize]byte{}, dirty: map[int64]bool{}}
	}
	return i
}

func (c *content) read(b []byte, off int64) int {
	n := int(max(0, min(int64(len(b)), c.size-off)))
	for done := 0; done < n; {
		at, in := (off+int64(done))/pageSize, int((off+int64(done))%pageSize)
		some := b[done:min(n, done+pageSize-in)]
		if p := c.pages[at]; p != nil {
			copy(some, p[in:])
		} else {
			clear(some)
		}
		done += len(some)
	}
	return n
}

func (c *content) write(b []byte, off int64) {
	c.size = max(c.size, off+int64(len(b)))
	for len(b) > 0 {
		at, in := off/pageSize, int(off%pageSize)
		p := new([pageSize]byte)
		if old := c.pages[at]; old != nil {
			*p = *old
		}
		n := copy(p[in:], b)
		c.pages[at], c.dirty[at] = p, true
		b, off = b[n:], off+int64(n)
	}
}

func (c *content) truncate(size int64) {
	if size < c.size {
		for at := range c.pages {
			if at*pageSize >= size {
				delete(c.pages, at)
				c.dirty[at] = true
			}
		}
		if in := size % pageSize; in != 0 && c.pages[size/pageSize] != nil {
			p := *c.pages[size/pageSize]
			clear(p[in:])
			c.pages[size/pageSize], c.dirty[size/pageSize] = &p, true
		}
	}
	c.size = size
}

// node connects an inode to the kernel.
type node struct {
	fs.Inode
	d *Disk
	i *inode
}

var (
	_ fs.NodeLookuper  = (*node)(nil)
	_ fs.NodeReaddirer = (*node)(nil)
	_ fs.NodeMkdirer   = (*node)(nil)
	_ fs.NodeCreater   = (*node)(nil)
	_ fs.NodeUnlinker  = (*node)(nil)
	_ fs.NodeRmdirer   = (*node)(nil)
	_ fs.NodeRenamer   = (*node)(nil)
	_ fs.NodeGetattrer = (*node)(nil)
	_ fs.NodeSetattrer = (*node)(nil)
	_ fs.NodeOpener    = (*node)(nil)
	_ fs.NodeReader    = (*node)(nil)
	_ fs.NodeWriter    = (*node)(nil)
	_ fs.NodeAllocater = (*node)(nil)
	_ fs.NodeFsyncer   = (*node)(nil)
	_ fs.NodeStatfser  = (*node)(nil)
)

func (n *node) reading(f func() syscall.Errno) syscall.Errno {
	n.d.mu.Lock()
	defer n.d.mu.Unlock()
	return f()
}

// writing runs f unless the power is off.
func (n *node) writing(f func() syscall.Errno) syscall.Errno {
	n.d.mu.Lock()
	defer n.d.mu.Unlock()
	if n.d.left == 0 {
		return syscall.EIO
	}
	n.d.left--
	return f()
}

func (n *node) child(ctx context.Context, i *inode, out *fuse.EntryOut) *fs.Inode {
	i.attr(&out.Attr)
	return n.NewInode(ctx, &node{d: n.d, i: i}, fs.StableAttr{Mode: i.mode & syscall.S_IFMT, Ino: i.id})
}

func (i *inode) attr(a *fuse.Attr) {
	a.Ino, a.Mode, a.Size, a.Blksize, a.Nlink = i.id, i.mode, uint64(i.now.size), pageSize, 1
	a.Blocks = uint64(len(i.now.pages)) * pageSize / 512
	a.Uid, a.Gid = uint32(syscall.Getuid()), uint32(syscall.Getgid())
}

// change is for what the kernel has already found to be allowed.
func (i *inode) change(c change) {
	c.apply(i.now.names)
	i.now.changes = append(i.now.changes, c)
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (child *fs.Inode, errno syscall.Errno) {
	return child, n.reading(func() syscall.Errno {
		i := n.i.now.names[name]
		if i == nil {
			return syscall.ENOENT
		}
		child = n.child(ctx, i, out)
		return 0
	})
}

func (n *node) Readdir(context.Context) (s fs.DirStream, errno syscall.Errno) {
	return s, n.reading(func() syscall.Errno {
		var list []fuse.DirEntry
		for name, i := range n.i.now.names {
			list = append(list, fuse.DirEntry{Name: name, Mode: i.mode, Ino: i.id})
		}
		s = fs.NewListDirStream(list)
		return 0
	})
}

func (n *node) add(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (child *fs.Inode, errno syscall.Errno) {
	return child, n.writing(func() syscall.Errno {
		if n.i.now.names[name] != nil {
			return syscall.EEXIST
		}
		i := n.d.newInode(mode)
		n.i.change(change{name: i})
		child = n.child(ctx, i, out)
		return 0
	})
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	return n.add(ctx, name, syscall.S_IFDIR|mode, out)
}

func (n *node) Create(ctx context.Context, name string, _ uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	child, errno := n.add(ctx, name, syscall.S_IFREG|mode, out)
	return child, nil, 0, errno
}

func (n *node) Unlink(_ context.Context, name string) syscall.Errno {
	return n.writing(func() syscall.Errno {
		n.i.change(change{name: nil})
		return 0
	})
}

func (n *node) Rmdir(_ context.Context, name string) syscall.Errno {
	return n.writing(func() syscall.Errno {
		if i := n.i.now.names[name]; i != nil && len(i.now.names) > 0 {
			return syscall.ENOTEMPTY
		}
		n.i.change(change{name: nil})
		return 0
	})
}

func (n *node) Rename(_ context.Context, name string, to fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	return n.writing(func() syscall.Errno {
		if flags != 0 {
			return syscall.EINVAL
		}
		if to.(*node).i != n.i {
			return syscall.EXDEV // no need for it so far
		}
		if i := n.i.now.names[newName]; i != nil && len(i.now.names) > 0 {
			return syscall.ENOTEMPTY
		}
		n.i.change(change{name: nil, newName: n.i.now.names[name]})
		return 0
	})
}

func (n *node) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	return n.reading(func() syscall.Errno {
		n.i.attr(&out.Attr)
		return 0
	})
}

func (n *node) Setattr(_ context.Context, _ fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	return n.writing(func() syscall.Errno {
		if size, ok := in.GetSize(); ok {
			n.i.now.truncate(int64(size))
		}
		n.i.attr(&out.Attr)
		return 0
	})
}

func (n *node) Open(context.Context, uint32) (fs.FileHandle, uint32, syscall.Errno) {
	return nil, 0, n.reading(func() syscall.Errno { return 0 })
}

func (n *node) Read(_ context.Context, _ fs.FileHandle, b []byte, off int64) (res fuse.ReadResult, errno syscall.Errno) {
	return res, n.reading(func() syscall.Errno {
		res = fuse.ReadResultData(b[:n.i.now.read(b, off)])
		return 0
	})
}

func (n *node) Write(_ context.Context, _ fs.FileHandle, b []byte, off int64) (uint32, syscall.Errno) {
	return uint32(len(b)), n.writing(func() syscall.Errno {
		n.i.now.write(b, off)
		return 0
	})
}

func (n *node) Allocate(_ context.Context, _ fs.FileHandle, off, size uint64, mode uint32) syscall.Errno {
	return n.writing(func() syscall.Errno {
		if mode != 0 {
			return syscall.EOPNOTSUPP
		}
		n.i.now.size = max(n.i.now.size, int64(off+size))
		return 0
	})
}

// Fsync is for files and directories alike.
func (n *node) Fsync(context.Context, fs.FileHandle, uint32) syscall.Errno {
	return n.writing(func() syscall.Errno {
		n.i.sync()
		return 0
	})
}

func (n *node) Statfs(_ context.Context, out *fuse.StatfsOut) syscall.Errno {
	out.Bsize, out.Frsize, out.NameLen = pageSize, pageSize, 255
	out.Blocks, out.Bfree, out.Bavail = 1<<28, 1<<28, 1<<28
	return 0
}
