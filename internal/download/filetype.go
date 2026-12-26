package download

import (
	"archive/zip"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// fileFamily is a coarse content classification derived from magic bytes. It is
// intentionally broader than a file extension because several extensions share
// a container (e.g. .mobi and .azw3 are both PDB/MOBI; .epub is a ZIP).
type fileFamily string

const (
	familyPDF  fileFamily = "pdf"
	familyZip  fileFamily = "zip"
	familyRar  fileFamily = "rar"
	familyMobi fileFamily = "mobi"
	familyMP3  fileFamily = "mp3"
	familyMP4  fileFamily = "mp4" // ISO base media: m4a/m4b/mp4
	familyDjVu fileFamily = "djvu"
	familyFB2  fileFamily = "fb2"
)

// familyExtensions maps a detected family to the upload extensions that are
// legitimately stored in that container. An extension not present for its
// detected family is a content/extension mismatch.
var familyExtensions = map[fileFamily]map[string]bool{
	familyPDF:  {".pdf": true},
	familyZip:  {".epub": true, ".zip": true},
	familyRar:  {".rar": true},
	familyMobi: {".mobi": true, ".azw3": true},
	familyMP3:  {".mp3": true},
	familyMP4:  {".m4b": true, ".m4a": true},
	familyDjVu: {".djvu": true},
	familyFB2:  {".fb2": true},
}

// detectFileFamily inspects the leading bytes of a file and returns its content
// family, or "" if the signature is not recognized.
func detectFileFamily(path string) (fileFamily, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	// The PDB type/creator fields are at offset 60-67. An FB2 root element can
	// come later, after the XML declaration and a stylesheet or comment.
	var h [1024]byte
	n, err := f.Read(h[:])
	if err != nil && err != io.EOF {
		return "", err
	}
	b := h[:n]

	switch {
	case len(b) >= 5 && string(b[:5]) == "%PDF-":
		return familyPDF, nil
	case len(b) >= 4 && b[0] == 0x50 && b[1] == 0x4B &&
		(b[2] == 0x03 || b[2] == 0x05 || b[2] == 0x07):
		return familyZip, nil // PK.. — ZIP/EPUB/CBZ
	case len(b) >= 4 && b[0] == 0x52 && b[1] == 0x61 && b[2] == 0x72 && b[3] == 0x21:
		return familyRar, nil // "Rar!"
	case len(b) >= 8 && string(b[4:8]) == "ftyp":
		return familyMP4, nil // ISO base media (m4a/m4b/mp4)
	case len(b) >= 3 && string(b[:3]) == "ID3":
		return familyMP3, nil // ID3v2-tagged MP3
	case len(b) >= 2 && b[0] == 0xFF && (b[1]&0xE0) == 0xE0:
		return familyMP3, nil // MPEG audio frame sync
	case len(b) >= 68 && string(b[60:64]) == "BOOK":
		return familyMobi, nil // PDB type "BOOK" (MOBI/AZW/AZW3)
	case len(b) >= 16 && string(b[:8]) == "AT&TFORM" && string(b[12:15]) == "DJV":
		return familyDjVu, nil // DJVU (one page) or DJVM (several)
	case bytes.HasPrefix(bytes.TrimLeft(b, "\ufeff \t\r\n"), []byte("<")) &&
		bytes.Contains(b, []byte("<FictionBook")):
		return familyFB2, nil
	}
	return "", nil
}

// signatureless lists the ebook formats detectFileFamily cannot always
// recognize. Their announced name is the only clue there is.
var signatureless = map[string]bool{
	".pdf": true, // some have junk before the %PDF- header
	".fb2": true, // UTF-16 ones
	".azw": true, ".kfx": true, ".lit": true, ".lrf": true,
	".rtf": true, ".txt": true, ".doc": true,
}

// downloadExtension returns the extension a downloaded file should have. The
// content decides; announced, the extension the server gave the file ("" when
// it gave none), only settles what the content leaves open. A file that neither
// identifies is an error, so that it is not filed as a book it may not be.
func downloadExtension(path, announced string) (string, error) {
	fam, err := detectFileFamily(path)
	if err != nil {
		return "", err
	}
	switch fam {
	case familyPDF:
		return ".pdf", nil
	case familyZip:
		return zipExtension(path, announced), nil
	case familyRar:
		return ".cbr", nil // RAR, likely CBR in ebook context
	case familyMobi:
		if announced == ".azw3" || announced == ".azw" {
			return announced, nil
		}
		return ".mobi", nil
	case familyDjVu:
		return ".djvu", nil
	case familyFB2:
		return ".fb2", nil
	case familyMP4:
		if announced == ".m4a" {
			return announced, nil
		}
		return ".m4b", nil
	case familyMP3:
		// The byte order mark of a UTF-16 text also reads as an MPEG frame sync.
		if !signatureless[announced] {
			return ".mp3", nil
		}
	}
	if signatureless[announced] {
		return announced, nil
	}
	return "", fmt.Errorf("unrecognized file format")
}

// zipExtension tells apart the book formats that are ZIP archives.
func zipExtension(path, announced string) string {
	zr, err := zip.OpenReader(path)
	if err != nil {
		// Damaged archive: nothing to look at but the announced name.
		if announced == ".epub" || announced == ".cbz" || announced == ".docx" {
			return announced
		}
		return ".zip"
	}
	defer zr.Close()

	if ok, err := isEPUB(path); err == nil && ok {
		return ".epub"
	}
	var images, fb2, others int
	for _, zf := range zr.File {
		name := strings.ToLower(zf.Name)
		switch ext := filepath.Ext(name); {
		case name == "meta-inf/container.xml":
			return ".epub" // readers open an EPUB that lacks its mimetype entry
		case zf.FileInfo().IsDir(), name == "comicinfo.xml":
		case comicPageExts[ext]:
			images++
		case ext == ".fb2":
			fb2++
		default:
			others++
		}
	}
	switch {
	case images > 0 && fb2+others == 0:
		return ".cbz"
	case fb2 == 1 && images+others == 0:
		return ".fb2.zip" // the usual name of a zipped FB2, which readers open
	case announced == ".cbz" || announced == ".docx":
		return announced
	}
	return ".zip"
}

var comicPageExts = map[string]bool{
	".jpg": true, ".jpeg": true, ".png": true, ".webp": true, ".gif": true, ".avif": true, ".jxl": true,
}

// ContentMatchesExtension reports whether a file's magic bytes are consistent
// with the declared extension. When the signature is unrecognized it returns
// (true, "") — the caller cannot prove a mismatch. For .epub it additionally
// requires a valid EPUB OCF structure so an arbitrary ZIP cannot pose as one.
func ContentMatchesExtension(path, ext string) (bool, fileFamily, error) {
	ext = strings.ToLower(ext)
	fam, err := detectFileFamily(path)
	if err != nil {
		return false, "", err
	}
	if fam == "" {
		return true, "", nil
	}
	if !familyExtensions[fam][ext] {
		return false, fam, nil
	}
	if ext == ".epub" {
		ok, err := isEPUB(path)
		if err != nil {
			return false, fam, err
		}
		return ok, fam, nil
	}
	return true, fam, nil
}

// isEPUB reports whether the file is a valid EPUB: a ZIP archive containing a
// "mimetype" entry whose content is exactly "application/epub+zip" (EPUB OCF).
func isEPUB(path string) (bool, error) {
	zr, err := zip.OpenReader(path)
	if err != nil {
		return false, nil // not even a readable ZIP
	}
	defer zr.Close()

	for _, zf := range zr.File {
		if zf.Name != "mimetype" {
			continue
		}
		rc, err := zf.Open()
		if err != nil {
			return false, err
		}
		data, err := io.ReadAll(io.LimitReader(rc, 64))
		rc.Close()
		if err != nil {
			return false, err
		}
		return bytes.Equal(bytes.TrimSpace(data), []byte("application/epub+zip")), nil
	}
	return false, nil
}
