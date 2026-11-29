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
	headerMagic    = "GODB"
	headerVersion  = 1
	superblockSize = 64
	headerSize     = 2 * superblockSize
)

type pageSet map[PageID]struct{}

func (pages pageSet) contains(id PageID) bool {
	_, ok := pages[id]
	return ok
}

type superblock struct {
	pageSize      uint64
	pageCount     uint64
	freeCount     uint64
	checkpointLSN uint64
	generation    uint64
}

func validatePageSize(pageSize uint64) error {
	if pageSize == 0 || pageSize > math.MaxInt {
		return fmt.Errorf("invalid page size %d: %w", pageSize, os.ErrInvalid)
	}
	return nil
}

func pageOffset(id PageID, pageSize uint64) int64 {
	return headerSize + int64(id)*int64(pageSize)
}

func checkedLayoutSize(pageSize, pageCount, freeCount uint64) (int64, error) {
	if pageCount > (math.MaxInt64-headerSize)/pageSize {
		return 0, errors.New("arena pages exceed file offset limit")
	}
	if freeCount > pageCount {
		return 0, errors.New("too many free pages")
	}
	end := pageOffset(PageID(pageCount), pageSize)
	if freeCount > uint64(math.MaxInt64-end)/8 {
		return 0, errors.New("arena free list exceeds file offset limit")
	}
	return end + int64(freeCount)*8, nil
}

func encodeSuperblock(block superblock) [superblockSize]byte {
	var slot [superblockSize]byte
	copy(slot[:4], headerMagic)
	binary.BigEndian.PutUint32(slot[4:8], headerVersion)
	binary.BigEndian.PutUint64(slot[8:16], block.pageSize)
	binary.BigEndian.PutUint64(slot[16:24], block.pageCount)
	binary.BigEndian.PutUint64(slot[24:32], block.freeCount)
	binary.BigEndian.PutUint64(slot[32:40], block.checkpointLSN)
	binary.BigEndian.PutUint64(slot[40:48], block.generation)
	binary.BigEndian.PutUint32(slot[60:], crc32.ChecksumIEEE(slot[:60]))
	return slot
}

func decodeSuperblock(slot []byte, index uint64) (superblock, error) {
	var empty superblock
	if string(slot[:4]) != headerMagic {
		return empty, errors.New("invalid arena superblock signature")
	}
	if version := binary.BigEndian.Uint32(slot[4:8]); version != headerVersion {
		return empty, fmt.Errorf("unsupported arena version %d", version)
	}
	if binary.BigEndian.Uint32(slot[60:]) != crc32.ChecksumIEEE(slot[:60]) {
		return empty, errors.New("invalid arena superblock checksum")
	}
	block := superblock{
		pageSize:      binary.BigEndian.Uint64(slot[8:16]),
		pageCount:     binary.BigEndian.Uint64(slot[16:24]),
		freeCount:     binary.BigEndian.Uint64(slot[24:32]),
		checkpointLSN: binary.BigEndian.Uint64(slot[32:40]),
		generation:    binary.BigEndian.Uint64(slot[40:48]),
	}
	if block.generation == 0 || block.generation%2 != index {
		return empty, errors.New("invalid arena superblock generation")
	}
	if err := validatePageSize(block.pageSize); err != nil {
		return empty, err
	}
	if _, err := checkedLayoutSize(block.pageSize, block.pageCount, block.freeCount); err != nil {
		return empty, err
	}
	return block, nil
}

func readSuperblock(file *os.File) (superblock, error) {
	var empty superblock
	var header [headerSize]byte
	if _, err := file.ReadAt(header[:], 0); err != nil {
		return empty, fmt.Errorf("read arena superblocks: %w", err)
	}
	first, firstErr := decodeSuperblock(header[:superblockSize], 0)
	second, secondErr := decodeSuperblock(header[superblockSize:], 1)
	switch {
	case firstErr != nil && secondErr != nil:
		return empty, errors.Join(firstErr, secondErr)
	case firstErr != nil:
		return second, nil
	case secondErr != nil || first.generation >= second.generation:
		return first, nil
	default:
		return second, nil
	}
}

func writeSuperblock(file *os.File, block superblock) error {
	if block.generation == 0 {
		return errors.New("arena superblock generation exhausted")
	}
	slot := encodeSuperblock(block)
	_, err := file.WriteAt(slot[:], int64(block.generation%2)*superblockSize)
	return err
}

func readFreeList(file *os.File, block superblock) (pageSet, error) {
	dataEnd := pageOffset(PageID(block.pageCount), block.pageSize)
	freeSize := int64(block.freeCount) * 8
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != dataEnd+freeSize {
		return nil, errors.New("invalid arena data length")
	}

	free := make(pageSet)
	var previous PageID
	reader := bufio.NewReader(io.NewSectionReader(file, dataEnd, freeSize))
	var entry [8]byte
	for i := range block.freeCount {
		if _, err := io.ReadFull(reader, entry[:]); err != nil {
			return nil, err
		}
		id := PageID(binary.BigEndian.Uint64(entry[:]))
		if uint64(id) >= block.pageCount || (i > 0 && id <= previous) {
			return nil, errors.New("invalid page ID in arena free list")
		}
		free[id] = struct{}{}
		previous = id
	}
	return free, nil
}

func writeFreeList(file *os.File, offset int64, free pageSet) error {
	if len(free) == 0 {
		return nil
	}
	writer := bufio.NewWriter(io.NewOffsetWriter(file, offset))
	var entry [8]byte
	for _, id := range slices.Sorted(maps.Keys(free)) {
		binary.BigEndian.PutUint64(entry[:], uint64(id))
		if _, err := writer.Write(entry[:]); err != nil {
			return err
		}
	}
	return writer.Flush()
}
