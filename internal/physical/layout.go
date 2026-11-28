package physical

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
)

const (
	headerMagic   = "GODB"
	headerVersion = 1
	headerSize    = 24
)

func validatePageSize(pageSize uint64) error {
	if pageSize == 0 || pageSize > math.MaxInt {
		return fmt.Errorf("invalid page size %d: %w", pageSize, os.ErrInvalid)
	}
	return nil
}

func encodeHeader(pageSize, freeCount uint64) [headerSize]byte {
	var header [headerSize]byte
	copy(header[:4], headerMagic)
	binary.BigEndian.PutUint32(header[4:8], headerVersion)
	binary.BigEndian.PutUint64(header[8:16], pageSize)
	binary.BigEndian.PutUint64(header[16:], freeCount)
	return header
}

func readHeader(file *os.File) (pageSize, freeCount uint64, err error) {
	var header [headerSize]byte
	if _, err := file.ReadAt(header[:], 0); err != nil {
		return 0, 0, fmt.Errorf("read arena header: %w", err)
	}
	if string(header[:4]) != headerMagic {
		return 0, 0, errors.New("invalid arena header signature")
	}
	version := binary.BigEndian.Uint32(header[4:8])
	if version != headerVersion {
		return 0, 0, fmt.Errorf("unsupported arena version %d", version)
	}
	pageSize = binary.BigEndian.Uint64(header[8:16])
	if err := validatePageSize(pageSize); err != nil {
		return 0, 0, err
	}
	return pageSize, binary.BigEndian.Uint64(header[16:]), nil
}

func readPageLayout(file *os.File, fileSize int64, pageSize, freeCount uint64) (uint64, map[PageID]bool, error) {
	if fileSize < headerSize || freeCount > uint64(fileSize-headerSize)/8 {
		return 0, nil, errors.New("invalid arena free list length")
	}
	dataSize := fileSize - headerSize - int64(freeCount)*8
	if dataSize%int64(pageSize) != 0 {
		return 0, nil, errors.New("invalid arena data length")
	}
	count := uint64(dataSize) / pageSize
	if freeCount > count {
		return 0, nil, errors.New("too many free pages")
	}
	free := make(map[PageID]bool)
	if freeCount > 0 {
		reader := bufio.NewReader(io.NewSectionReader(file, headerSize+dataSize, int64(freeCount)*8))
		var entry [8]byte
		for range freeCount {
			if _, err := io.ReadFull(reader, entry[:]); err != nil {
				return 0, nil, err
			}
			id := PageID(binary.BigEndian.Uint64(entry[:]))
			if uint64(id) >= count || free[id] {
				return 0, nil, errors.New("invalid page ID in arena free list")
			}
			free[id] = true
		}
	}
	return count, free, nil
}

func writeFreeList(snapshot *os.File, offset int64, free map[PageID]bool) error {
	if len(free) == 0 {
		return nil
	}
	if uint64(len(free)) > uint64(math.MaxInt64-offset)/8 {
		return errors.New("arena free list exceeds file offset limit")
	}
	writer := bufio.NewWriter(io.NewOffsetWriter(snapshot, offset))
	var entry [8]byte
	for _, id := range slices.Sorted(maps.Keys(free)) {
		binary.BigEndian.PutUint64(entry[:], uint64(id))
		if _, err := writer.Write(entry[:]); err != nil {
			return err
		}
	}
	return writer.Flush()
}
