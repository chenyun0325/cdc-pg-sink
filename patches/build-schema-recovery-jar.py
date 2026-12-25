"""Replace the regular schema coordinator and preserve all other JAR entries."""

import argparse
import hashlib
import zipfile
from pathlib import Path

ENTRY = "org/apache/flink/cdc/runtime/operators/schema/regular/SchemaCoordinator.class"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("coordinator_class", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if args.original.resolve() == args.output.resolve():
        parser.error("The output must differ from the original JAR.")

    replacement = args.coordinator_class.read_bytes()
    if replacement[:8] != b"\xca\xfe\xba\xbe\x00\x00\x00\x37":
        parser.error("Compile SchemaCoordinator with javac --release 11.")
    with zipfile.ZipFile(args.original) as original:
        if original.namelist().count(ENTRY) != 1:
            parser.error("Expected one regular SchemaCoordinator in the original JAR.")
        with zipfile.ZipFile(args.output, "w") as patched:
            patched.comment = original.comment
            for member in original.infolist():
                data = replacement if member.filename == ENTRY else original.read(member)
                patched.writestr(member, data)

    with zipfile.ZipFile(args.original) as original, zipfile.ZipFile(args.output) as patched:
        before = [(m.filename, m.CRC) for m in original.infolist()]
        after = [(m.filename, m.CRC) for m in patched.infolist()]
        assert [name for name, _ in before] == [name for name, _ in after]
        assert [a[0] for a, b in zip(before, after) if a != b] == [ENTRY]
        assert patched.testzip() is None
    print(f"{hashlib.sha256(args.output.read_bytes()).hexdigest()}  {args.output}")


if __name__ == "__main__":
    main()
