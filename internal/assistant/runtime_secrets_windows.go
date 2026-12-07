//go:build windows

package assistant

import (
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/windows"
)

func ownerOnlyRuntimeSecretHandle(file *os.File, sid *windows.SID) bool {
	sd, err := windows.GetSecurityInfo(
		windows.Handle(file.Fd()),
		windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION,
	)
	if err != nil {
		return false
	}
	owner, _, err := sd.Owner()
	if err != nil || !sid.Equals(owner) {
		return false
	}
	control, _, err := sd.Control()
	if err != nil || control&windows.SE_DACL_PROTECTED == 0 {
		return false
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil || acl.AceCount != 1 {
		return false
	}
	var ace *windows.ACCESS_ALLOWED_ACE
	return windows.GetAce(acl, 0, &ace) == nil &&
		ace.Header.AceType == windows.ACCESS_ALLOWED_ACE_TYPE &&
		sid.Equals((*windows.SID)(unsafe.Pointer(&ace.SidStart)))
}

func createOwnerOnlyRuntimeSecretFile(dir string) (*os.File, error) {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, err
	}
	sid := user.User.Sid
	sd, err := windows.SecurityDescriptorFromString("O:" + sid.String() + "D:P(A;;FA;;;" + sid.String() + ")")
	if err != nil {
		return nil, err
	}
	attrs := windows.SecurityAttributes{SecurityDescriptor: sd}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	name := filepath.Join(dir, ".runtime-secrets-"+rand.Text())
	pathPtr, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(
		pathPtr,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		0,
		&attrs,
		windows.CREATE_NEW,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(h), name)
	if !ownerOnlyRuntimeSecretHandle(file, sid) {
		file.Close()
		os.Remove(name)
		return nil, errors.New("unsafe runtime secret file permissions")
	}
	return file, nil
}

func verifyOwnerOnlyRuntimeSecretFile(f *os.File) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("unsafe runtime secret file type")
	}
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	if !ownerOnlyRuntimeSecretHandle(f, user.User.Sid) {
		return errors.New("unsafe runtime secret file permissions")
	}
	return nil
}

func readOwnerOnlyRuntimeSecretFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if err := verifyOwnerOnlyRuntimeSecretFile(f); err != nil {
		return nil, err
	}
	return io.ReadAll(io.LimitReader(f, 128<<10))
}
