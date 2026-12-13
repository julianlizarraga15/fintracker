"""Store or recover the ASUS emergency copy using Windows Credential Manager."""
import argparse
import ctypes as ct
from ctypes import wintypes as win
import sys

GENERIC = 1
LOCAL_MACHINE = 2
NOT_FOUND = 1168
TARGET = "Fintracker/homelab/"


class Credential(ct.Structure):
    _fields_ = [
        ("Flags", win.DWORD), ("Type", win.DWORD), ("TargetName", win.LPWSTR),
        ("Comment", win.LPWSTR), ("LastWritten", win.FILETIME),
        ("CredentialBlobSize", win.DWORD), ("CredentialBlob", ct.c_void_p),
        ("Persist", win.DWORD), ("AttributeCount", win.DWORD),
        ("Attributes", ct.c_void_p), ("TargetAlias", win.LPWSTR), ("UserName", win.LPWSTR),
    ]


api = ct.WinDLL("Advapi32", use_last_error=True)


def read(target):
    result = ct.POINTER(Credential)()
    if not api.CredReadW(target, GENERIC, 0, ct.byref(result)):
        if ct.get_last_error() == NOT_FOUND:
            return None
        raise ct.WinError(ct.get_last_error())
    try:
        entry = result.contents
        return ct.string_at(entry.CredentialBlob, entry.CredentialBlobSize).decode("utf-16-le")
    finally:
        api.CredFree(result)


def save(target, text):
    if not text or read(target) is not None:
        sys.exit("Empty input or existing credential. Choose a new version.")
    blob = text.encode("utf-16-le")
    buffer = ct.create_string_buffer(blob)
    entry = Credential(Type=GENERIC, TargetName=target, UserName="homelab",
                       CredentialBlobSize=len(blob), CredentialBlob=ct.addressof(buffer),
                       Persist=LOCAL_MACHINE)
    if not api.CredWriteW(ct.byref(entry), 0):
        raise ct.WinError(ct.get_last_error())
    if read(target) != text:
        sys.exit("Credential verification failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["save", "restore"])
    parser.add_argument("name")
    args = parser.parse_args()
    target = TARGET + args.name
    if args.action == "save":
        save(target, sys.stdin.buffer.read().decode())
    else:
        if sys.stdout.isatty():
            sys.exit("Redirect output to a protected file or pipe")
        value = read(target)
        if not value:
            sys.exit("Missing credential")
        sys.stdout.buffer.write(value.encode())
