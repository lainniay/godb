package physical

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"os"
	"slices"
)

const (
	walMagic        = "GWAL"
	walHeaderPrefix = 40
	walFramePrefix  = 36
	walChecksumSize = 4
	walMinFrame     = walFramePrefix + walChecksumSize
	walPageIDSize   = 8
)

type walBase struct {
	lsn       uint64
	pageCount uint64
	free      pageSet
}

type walState struct {
	walBase
	index map[PageID]int64
	end   int64
}

type recoveryStats struct {
	walFound         bool
	replayedFrames   uint64
	ignoredTailBytes int64
}

func writeWALHeader(file *os.File, pageSize uint64, base walBase) (int64, error) {
	var prefix [walHeaderPrefix]byte
	copy(prefix[:4], walMagic)
	binary.BigEndian.PutUint32(prefix[4:8], headerVersion)
	binary.BigEndian.PutUint64(prefix[8:16], pageSize)
	binary.BigEndian.PutUint64(prefix[16:24], base.lsn)
	binary.BigEndian.PutUint64(prefix[24:32], base.pageCount)
	binary.BigEndian.PutUint64(prefix[32:40], uint64(len(base.free)))

	buffer := bufio.NewWriter(io.NewOffsetWriter(file, 0))
	crc := crc32.NewIEEE()
	out := io.MultiWriter(buffer, crc)
	if _, err := out.Write(prefix[:]); err != nil {
		return 0, err
	}
	var entry [walPageIDSize]byte
	for _, id := range slices.Sorted(maps.Keys(base.free)) {
		binary.BigEndian.PutUint64(entry[:], uint64(id))
		if _, err := out.Write(entry[:]); err != nil {
			return 0, err
		}
	}
	var checksum [walChecksumSize]byte
	binary.BigEndian.PutUint32(checksum[:], crc.Sum32())
	if _, err := buffer.Write(checksum[:]); err != nil {
		return 0, err
	}
	return walHeaderPrefix + int64(len(base.free))*walPageIDSize + walChecksumSize, buffer.Flush()
}

func walFrameSize(pageSize, removed, added, dirty uint64) (int64, error) {
	prefix := uint64(walMinFrame) + (removed+added)*walPageIDSize
	entrySize := pageSize + walPageIDSize
	if dirty > (math.MaxInt64-prefix)/entrySize {
		return 0, errors.New("WAL frame exceeds file offset limit")
	}
	return int64(prefix + dirty*entrySize), nil
}

func appendWALFrame(file *os.File, pageSize uint64, current walState, pageCount uint64, removed, added []PageID, dirty map[PageID][]byte) (map[PageID]int64, int64, error) {
	if uint64(len(removed)) > math.MaxUint32 || uint64(len(added)) > math.MaxUint32 || uint64(len(dirty)) > math.MaxUint32 {
		return nil, 0, errors.New("too many pages in WAL frame")
	}
	if current.lsn == math.MaxUint64 {
		return nil, 0, errors.New("WAL LSN exhausted")
	}
	length, err := walFrameSize(pageSize, uint64(len(removed)), uint64(len(added)), uint64(len(dirty)))
	if err != nil {
		return nil, 0, err
	}
	if length > math.MaxInt64-current.end {
		return nil, 0, errors.New("WAL exceeds file offset limit")
	}

	var prefix [walFramePrefix]byte
	binary.BigEndian.PutUint64(prefix[:8], uint64(length))
	binary.BigEndian.PutUint64(prefix[8:16], current.lsn+1)
	binary.BigEndian.PutUint64(prefix[16:24], pageCount)
	binary.BigEndian.PutUint32(prefix[24:28], uint32(len(removed)))
	binary.BigEndian.PutUint32(prefix[28:32], uint32(len(added)))
	binary.BigEndian.PutUint32(prefix[32:36], uint32(len(dirty)))

	buffer := bufio.NewWriter(io.NewOffsetWriter(file, current.end))
	crc := crc32.NewIEEE()
	out := io.MultiWriter(buffer, crc)
	if _, err := out.Write(prefix[:]); err != nil {
		return nil, 0, err
	}
	var entry [walPageIDSize]byte
	for _, ids := range [2][]PageID{removed, added} {
		for _, id := range ids {
			binary.BigEndian.PutUint64(entry[:], uint64(id))
			if _, err := out.Write(entry[:]); err != nil {
				return nil, 0, err
			}
		}
	}
	offsets := make(map[PageID]int64, len(dirty))
	offset := current.end + walFramePrefix + (int64(len(removed))+int64(len(added)))*walPageIDSize
	var zeros [4096]byte
	for _, id := range slices.Sorted(maps.Keys(dirty)) {
		data := dirty[id]
		if uint64(len(data)) > pageSize {
			panic("oversized page image in WAL")
		}
		binary.BigEndian.PutUint64(entry[:], uint64(id))
		if _, err := out.Write(entry[:]); err != nil {
			return nil, 0, err
		}
		if _, err := out.Write(data); err != nil {
			return nil, 0, err
		}
		for remaining := pageSize - uint64(len(data)); remaining != 0; {
			size := min(remaining, uint64(len(zeros)))
			if _, err := out.Write(zeros[:size]); err != nil {
				return nil, 0, err
			}
			remaining -= size
		}
		offsets[id] = offset + walPageIDSize
		offset += walPageIDSize + int64(pageSize)
	}
	var checksum [walChecksumSize]byte
	binary.BigEndian.PutUint32(checksum[:], crc.Sum32())
	if _, err := buffer.Write(checksum[:]); err != nil {
		return nil, 0, err
	}
	end := current.end + length
	if err := buffer.Flush(); err != nil {
		return nil, 0, err
	}
	return offsets, end, nil
}

func scanWAL(file *os.File, sb superblock) (walState, recoveryStats, error) {
	var empty recoveryStats
	info, err := file.Stat()
	if err != nil {
		return walState{}, empty, err
	}
	size := info.Size()
	var checksumBuffer [32 * 1024]byte
	state, err := readWALHeader(file, size, sb, checksumBuffer[:])
	if err != nil {
		return walState{}, empty, err
	}
	baseLSN := state.lsn
	for size-state.end >= walMinFrame {
		next, err := scanWALFrame(file, size, sb.pageSize, &state, checksumBuffer[:])
		if err != nil {
			return walState{}, empty, fmt.Errorf("WAL frame at %d: %w", state.end, err)
		}
		if !next {
			break
		}
		if state.lsn == sb.checkpointLSN && (state.pageCount != sb.pageCount || uint64(len(state.free)) != sb.freeCount) {
			return walState{}, empty, errors.New("WAL frame does not match checkpoint metadata")
		}
	}
	if state.lsn < sb.checkpointLSN {
		return walState{}, empty, errors.New("WAL does not reach the checkpoint LSN")
	}
	return state, recoveryStats{
		walFound:         true,
		replayedFrames:   state.lsn - baseLSN,
		ignoredTailBytes: size - state.end,
	}, nil
}

func readWALHeader(file *os.File, fileSize int64, sb superblock, checksumBuffer []byte) (walState, error) {
	var prefix [walHeaderPrefix]byte
	if _, err := file.ReadAt(prefix[:], 0); err != nil {
		return walState{}, err
	}
	if string(prefix[:4]) != walMagic || binary.BigEndian.Uint32(prefix[4:8]) != headerVersion {
		return walState{}, errors.New("invalid WAL signature or version")
	}
	if binary.BigEndian.Uint64(prefix[8:16]) != sb.pageSize {
		return walState{}, errors.New("WAL page size does not match main file")
	}
	state := walState{
		walBase: walBase{
			lsn:       binary.BigEndian.Uint64(prefix[16:24]),
			pageCount: binary.BigEndian.Uint64(prefix[24:32]),
		},
	}
	if state.lsn > sb.checkpointLSN {
		return walState{}, errors.New("WAL base LSN exceeds checkpoint LSN")
	}
	freeCount := binary.BigEndian.Uint64(prefix[32:40])
	if fileSize < walHeaderPrefix+walChecksumSize || freeCount > uint64(fileSize-walHeaderPrefix-walChecksumSize)/walPageIDSize {
		return walState{}, errors.New("invalid WAL header size")
	}
	if _, err := checkedLayoutSize(sb.pageSize, state.pageCount, freeCount); err != nil {
		return walState{}, err
	}
	if state.lsn == sb.checkpointLSN && (state.pageCount != sb.pageCount || freeCount != sb.freeCount) {
		return walState{}, errors.New("WAL base does not match checkpoint metadata")
	}
	state.end = walHeaderPrefix + int64(freeCount)*walPageIDSize + walChecksumSize
	valid, err := walChecksumMatches(file, 0, state.end, checksumBuffer)
	if err != nil {
		return walState{}, err
	}
	if !valid {
		return walState{}, errors.New("invalid WAL header checksum")
	}
	state.free = make(pageSet)
	state.index = make(map[PageID]int64)
	in := walIDReader{
		reader: bufio.NewReader(io.NewSectionReader(file, walHeaderPrefix, int64(freeCount)*walPageIDSize)),
	}
	var previous PageID
	for i := range freeCount {
		id, err := in.read()
		if err != nil {
			return walState{}, err
		}
		if uint64(id) >= state.pageCount || (i > 0 && id <= previous) {
			return walState{}, fmt.Errorf("invalid WAL base free page %d", id)
		}
		state.free[id] = struct{}{}
		previous = id
	}
	return state, nil
}

func walChecksumMatches(file *os.File, start, length int64, buffer []byte) (bool, error) {
	var checksum [walChecksumSize]byte
	if _, err := file.ReadAt(checksum[:], start+length-walChecksumSize); err != nil {
		return false, err
	}
	crc := crc32.NewIEEE()
	n, err := io.CopyBuffer(crc, io.NewSectionReader(file, start, length-walChecksumSize), buffer)
	if err != nil {
		return false, err
	}
	if n != length-walChecksumSize {
		return false, io.ErrUnexpectedEOF
	}
	return crc.Sum32() == binary.BigEndian.Uint32(checksum[:]), nil
}

type walIDReader struct {
	reader io.Reader
	buffer [walPageIDSize]byte
}

func (r *walIDReader) read() (PageID, error) {
	if _, err := io.ReadFull(r.reader, r.buffer[:]); err != nil {
		return 0, err
	}
	return PageID(binary.BigEndian.Uint64(r.buffer[:])), nil
}

func scanWALFrame(file *os.File, fileSize int64, pageSize uint64, state *walState, checksumBuffer []byte) (bool, error) {
	var prefix [walFramePrefix]byte
	if _, err := file.ReadAt(prefix[:], state.end); err != nil {
		return false, err
	}
	remaining := fileSize - state.end
	length := binary.BigEndian.Uint64(prefix[:8])
	if length < walMinFrame || length > uint64(remaining) {
		return false, checkDamagedWALTail(file, state.end, remaining, pageSize, state.lsn, checksumBuffer)
	}
	valid, checksumErr := walChecksumMatches(file, state.end, int64(length), checksumBuffer)
	if checksumErr != nil {
		return false, checksumErr
	}
	if !valid {
		return false, checkDamagedWALTail(file, state.end, remaining, pageSize, state.lsn, checksumBuffer)
	}
	removed := uint64(binary.BigEndian.Uint32(prefix[24:28]))
	added := uint64(binary.BigEndian.Uint32(prefix[28:32]))
	dirty := uint64(binary.BigEndian.Uint32(prefix[32:36]))
	expected, err := walFrameSize(pageSize, removed, added, dirty)
	if err != nil || uint64(expected) != length {
		return false, errors.New("WAL frame length does not match item counts")
	}
	lsn := binary.BigEndian.Uint64(prefix[8:16])
	count := binary.BigEndian.Uint64(prefix[16:24])
	if state.lsn == math.MaxUint64 || lsn != state.lsn+1 {
		return false, errors.New("nonconsecutive WAL LSN")
	}
	if removed > uint64(len(state.free)) {
		return false, errors.New("invalid number of removed WAL free pages")
	}
	if _, err := checkedLayoutSize(pageSize, count, uint64(len(state.free))-removed+added); err != nil {
		return false, err
	}
	offset := state.end + walFramePrefix
	in := walIDReader{
		reader: bufio.NewReader(io.NewSectionReader(file, offset, int64(removed+added)*walPageIDSize)),
	}
	allocated := make(pageSet)
	for range removed {
		id, err := in.read()
		if err != nil {
			return false, err
		}
		if !state.free.contains(id) {
			return false, fmt.Errorf("invalid removed WAL free page %d", id)
		}
		delete(state.free, id)
		if uint64(id) < count {
			allocated[id] = struct{}{}
		}
	}
	var newFree uint64
	for range added {
		id, err := in.read()
		if err != nil {
			return false, err
		}
		if uint64(id) >= count || state.free.contains(id) || allocated.contains(id) {
			return false, fmt.Errorf("WAL adds invalid or duplicate free page %d", id)
		}
		state.free[id] = struct{}{}
		delete(state.index, id)
		if uint64(id) >= state.pageCount {
			newFree++
		}
	}
	var newImages uint64
	offset += int64(removed+added) * walPageIDSize
	for range dirty {
		var entry [walPageIDSize]byte
		if _, err := file.ReadAt(entry[:], offset); err != nil {
			return false, err
		}
		id := PageID(binary.BigEndian.Uint64(entry[:]))
		if uint64(id) >= count || state.free.contains(id) || state.index[id] >= state.end {
			return false, fmt.Errorf("invalid WAL page image for page %d", id)
		}
		delete(allocated, id)
		state.index[id] = offset + walPageIDSize
		offset += walPageIDSize + int64(pageSize)
		if uint64(id) >= state.pageCount {
			newImages++
		}
	}
	if len(allocated) != 0 || (count > state.pageCount && newImages+newFree != count-state.pageCount) {
		return false, errors.New("WAL frame omits a newly allocated page image")
	}
	if count < state.pageCount {
		for id := range state.free {
			if uint64(id) >= count {
				return false, fmt.Errorf("WAL retains truncated free page %d", id)
			}
		}
		for id := range state.index {
			if uint64(id) >= count {
				delete(state.index, id)
			}
		}
	}
	state.lsn, state.pageCount, state.end = lsn, count, state.end+int64(length)
	return true, nil
}

func checkDamagedWALTail(file *os.File, start, remaining int64, pageSize, lastLSN uint64, checksumBuffer []byte) error {
	if lastLSN > math.MaxUint64-2 {
		return nil
	}
	// 损坏的长度可能跨过后续帧，按长度、LSN 和 CRC 识别有效的后续提交
	var window [32 * 1024]byte
	end := start + remaining
	for offset := start + 1; end-offset >= walMinFrame; {
		n := int(min(int64(len(window)), end-offset))
		if _, err := file.ReadAt(window[:n], offset); err != nil {
			return err
		}
		for candidate := range n - walFramePrefix + 1 {
			prefix := window[candidate : candidate+walFramePrefix]
			length := binary.BigEndian.Uint64(prefix[:8])
			position := offset + int64(candidate)
			if length < walMinFrame || length > uint64(end-position) || binary.BigEndian.Uint64(prefix[8:16]) < lastLSN+2 {
				continue
			}
			removed := uint64(binary.BigEndian.Uint32(prefix[24:28]))
			added := uint64(binary.BigEndian.Uint32(prefix[28:32]))
			dirty := uint64(binary.BigEndian.Uint32(prefix[32:36]))
			size, err := walFrameSize(pageSize, removed, added, dirty)
			if err != nil || uint64(size) != length {
				continue
			}
			valid, err := walChecksumMatches(file, position, size, checksumBuffer)
			if err != nil {
				return err
			}
			if valid {
				return fmt.Errorf("damaged WAL frame before valid frame at %d", position)
			}
		}
		offset += int64(n - walFramePrefix + 1)
	}
	return nil
}
