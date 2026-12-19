use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, Write},
    path::{Component, Path, PathBuf},
};

use flate2::read::MultiGzDecoder;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use tempfile::NamedTempFile;

use crate::{Error, Result};

pub fn parse_env(content: &str) -> Result<Map<String, Value>> {
    let mut values = Map::new();
    for (index, line) in content.lines().enumerate() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let invalid = |reason| Error::Environment {
            line: index + 1,
            reason,
        };
        let (name, value) = line
            .split_once('=')
            .filter(|(name, _)| valid_env_name(name))
            .ok_or_else(|| invalid("invalid variable name"))?;
        if values.contains_key(name) {
            return Err(invalid("duplicate variable"));
        }
        let value = parse_env_value(value).ok_or_else(|| invalid("invalid value"))?;
        values.insert(name.to_owned(), value);
    }
    Ok(values)
}

pub fn read_env(path: impl AsRef<Path>) -> Result<Map<String, Value>> {
    parse_env(&fs::read_to_string(path)?)
}

fn valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

pub fn parse_env_value(value: &str) -> Option<Value> {
    if value.starts_with('"') {
        return serde_json::from_str::<String>(value)
            .ok()
            .map(Value::String);
    }
    if let Some(quoted) = value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
    {
        let mut content = String::new();
        let mut characters = quoted.chars().peekable();
        while let Some(character) = characters.next() {
            if character == '\\' && matches!(characters.peek(), Some('\'' | '\\')) {
                content.extend(characters.next());
            } else {
                content.push(character);
            }
        }
        return serde_json::from_str(&content)
            .ok()
            .filter(|value: &Value| value.is_object() || value.is_array());
    }
    if !value
        .chars()
        .all(|character| character.is_alphanumeric() || "_@%+:,./=-".contains(character))
    {
        return None;
    }
    Some(serde_json::from_str(value).unwrap_or_else(|_| Value::String(value.to_owned())))
}

pub fn extract_pepeunit_archive(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
) -> Result<()> {
    let mut source = BufReader::new(File::open(source)?);
    let prefix = source.fill_buf()?;
    if prefix.starts_with(b"PK") {
        return extract_zip(source, destination.as_ref());
    }
    let input: Box<dyn Read> = if prefix.starts_with(&[0x1f, 0x8b]) {
        Box::new(MultiGzDecoder::new(source))
    } else {
        Box::new(source)
    };
    fs::create_dir_all(destination.as_ref())?;
    let mut archive = tar::Archive::new(input);
    for entry in archive.entries()? {
        let mut entry = entry?;
        check_archive_path(&entry.path()?)?;
        let kind = entry.header().entry_type();
        if !(kind.is_dir() || kind.is_file()) {
            return Err(Error::Firmware(
                "Firmware archives require regular files or directories",
            ));
        }
        if !entry.unpack_in(destination.as_ref())? {
            return Err(Error::Firmware(
                "Archive entry is outside the installation directory",
            ));
        }
    }
    io::copy(&mut archive.into_inner(), &mut io::sink())?;
    Ok(())
}

fn extract_zip(source: BufReader<File>, destination: &Path) -> Result<()> {
    let mut archive =
        zip::ZipArchive::new(source).map_err(|_| Error::Firmware("Invalid firmware ZIP"))?;
    for index in 0..archive.len() {
        let mut entry = archive
            .by_index(index)
            .map_err(|_| Error::Firmware("Invalid firmware ZIP entry"))?;
        let path = entry.enclosed_name().ok_or(Error::Firmware(
            "Archive entry is outside the installation directory",
        ))?;
        check_archive_path(&path)?;
        if entry.is_symlink() {
            return Err(Error::Firmware(
                "Firmware archives require regular files or directories",
            ));
        }
        let target = destination.join(path);
        if entry.is_dir() {
            fs::create_dir_all(target)?;
        } else {
            fs::create_dir_all(parent_directory(&target))?;
            let mut file = File::create(target)?;
            io::copy(&mut entry, &mut file)?;
            #[cfg(unix)]
            if let Some(mode) = entry.unix_mode() {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(fs::Permissions::from_mode(mode & 0o777))?;
            }
        }
    }
    Ok(())
}

fn check_archive_path(path: &Path) -> Result<()> {
    if path
        .components()
        .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
        && !path.to_string_lossy().contains('\\')
    {
        Ok(())
    } else {
        Err(Error::Firmware(
            "Archive entry is outside the installation directory",
        ))
    }
}

pub(crate) fn is_executable(path: &Path) -> Result<bool> {
    let mut file = File::open(path)?;
    let mut prefix = [0; 4];
    match file.read_exact(&mut prefix) {
        Ok(()) => Ok(prefix.starts_with(b"\x7fELF")
            || prefix.starts_with(b"MZ")
            || matches!(
                prefix,
                [0xfe, 0xed, 0xfa, 0xce]
                    | [0xfe, 0xed, 0xfa, 0xcf]
                    | [0xce, 0xfa, 0xed, 0xfe]
                    | [0xcf, 0xfa, 0xed, 0xfe]
                    | [0xca, 0xfe, 0xba, 0xbe]
                    | [0xca, 0xfe, 0xba, 0xbf]
            )),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub fn copy_directory_contents(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
) -> Result<()> {
    let mut installation = Installation::default();
    installation.copy_directory(source.as_ref(), destination.as_ref())?;
    installation.commit();
    Ok(())
}

fn copy_contents(
    source: &Path,
    destination: &Path,
    root: &Path,
    ancestors: &mut Vec<PathBuf>,
    installation: &mut Installation,
) -> Result<()> {
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        let source = fs::canonicalize(entry.path())?;
        if !source.starts_with(root) {
            return Err(Error::Firmware(
                "Archive entry resolves outside the installation directory",
            ));
        }
        let metadata = fs::metadata(&source)?;
        if metadata.is_dir() {
            if ancestors.contains(&source) {
                return Err(Error::Firmware("Archive contains a directory cycle"));
            }
            installation.create_directory(&target)?;
            ancestors.push(source.clone());
            copy_contents(&source, &target, root, ancestors, installation)?;
            ancestors.pop();
        } else if metadata.is_file() {
            let temporary = NamedTempFile::new_in(destination)?;
            fs::copy(source, temporary.path())?;
            installation.place(temporary, &target)?;
        } else {
            return Err(Error::Firmware(
                "Installation requires regular files or directories",
            ));
        }
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct Installation(Vec<InstalledPath>);

enum InstalledPath {
    File(PathBuf, Option<NamedTempFile>),
    Directory(PathBuf),
}

impl Installation {
    pub(crate) fn replace_executable(&mut self, source: &Path, destination: &Path) -> Result<()> {
        let permissions = fs::metadata(destination)?.permissions();
        let pending = NamedTempFile::new_in(parent_directory(destination))?;
        fs::copy(source, pending.path())?;
        fs::set_permissions(pending.path(), permissions)?;
        self.place(pending, destination)
    }

    pub(crate) fn copy_directory(&mut self, source: &Path, destination: &Path) -> Result<()> {
        let source = fs::canonicalize(source)?;
        fs::create_dir_all(destination)?;
        let destination = fs::canonicalize(destination)?;
        if destination.starts_with(&source) {
            return Err(Error::Firmware("Cannot copy a directory into itself"));
        }
        copy_contents(
            &source,
            &destination,
            &source,
            &mut vec![source.clone()],
            self,
        )
    }

    pub(crate) fn write(&mut self, path: &Path, content: &[u8]) -> Result<()> {
        let parent = parent_directory(path);
        fs::create_dir_all(parent)?;
        let mut temporary = NamedTempFile::new_in(parent)?;
        temporary.write_all(content)?;
        self.place(temporary, path)
    }

    fn place(&mut self, pending: NamedTempFile, target: &Path) -> Result<()> {
        let backup = match fs::symlink_metadata(target) {
            Ok(metadata) if metadata.is_file() => {
                let backup = NamedTempFile::new_in(parent_directory(target))?;
                fs::copy(target, backup.path())?;
                Some(backup)
            }
            Ok(_) => return Err(Error::Firmware("Installation path is not a regular file")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        pending.persist(target).map_err(|error| error.error)?;
        self.0.push(InstalledPath::File(target.to_owned(), backup));
        Ok(())
    }

    fn create_directory(&mut self, path: &Path) -> Result<()> {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_dir() => Ok(()),
            Ok(_) => Err(Error::Firmware("Installation path is not a directory")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir(path)?;
                self.0.push(InstalledPath::Directory(path.to_owned()));
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn commit(mut self) {
        self.0.clear();
    }
}

impl Drop for Installation {
    fn drop(&mut self) {
        for entry in self.0.drain(..).rev() {
            match entry {
                InstalledPath::File(path, Some(backup)) => {
                    let _ = backup.persist(path);
                }
                InstalledPath::File(path, None) => {
                    let _ = fs::remove_file(path);
                }
                InstalledPath::Directory(path) => {
                    let _ = fs::remove_dir(path);
                }
            }
        }
    }
}

pub(crate) fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

pub(crate) fn write_atomic(path: &Path, content: &[u8]) -> Result<()> {
    let parent = parent_directory(path);
    fs::create_dir_all(parent)?;
    let mut temporary = NamedTempFile::new_in(parent)?;
    temporary.write_all(content)?;
    temporary.persist(path).map_err(|error| error.error)?;
    Ok(())
}

pub fn append_ndjson_with_limit<T: Serialize>(
    path: impl AsRef<Path>,
    value: &T,
    max_lines: usize,
) -> Result<()> {
    let path = path.as_ref();
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    fs::create_dir_all(parent_directory(path))?;
    let mut file = OpenOptions::new().append(true).create(true).open(path)?;
    file.write_all(&line)?;
    drop(file);
    if max_lines > 0 {
        trim_ndjson(path, max_lines)?;
    }
    Ok(())
}

pub fn iter_ndjson<T: DeserializeOwned>(path: impl AsRef<Path>) -> Result<impl Iterator<Item = T>> {
    let file = match File::open(path) {
        Ok(file) => Some(file),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    Ok(file
        .into_iter()
        .flat_map(|file| {
            BufReader::new(file)
                .lines()
                .map_while(std::result::Result::ok)
        })
        .filter_map(|line| serde_json::from_str(&line).ok()))
}

fn trim_ndjson(path: &Path, max_lines: usize) -> Result<()> {
    let mut source = BufReader::new(File::open(path)?);
    let mut line = Vec::new();
    let mut line_count = 0usize;
    while source.read_until(b'\n', &mut line)? > 0 {
        line_count += 1;
        line.clear();
    }
    if let Some(skip) = line_count.checked_sub(max_lines).filter(|skip| *skip > 0) {
        source.rewind()?;
        for _ in 0..skip {
            source.skip_until(b'\n')?;
        }
        let mut target = NamedTempFile::new_in(parent_directory(path))?;
        io::copy(&mut source, &mut target)?;
        target
            .as_file()
            .set_permissions(source.get_ref().metadata()?.permissions())?;
        target.persist(path).map_err(|error| error.error)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Installation, fs};

    #[test]
    fn a_failed_installation_keeps_previous_files() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let existing = root.join("working-program");
        let added = root.join("added-file");
        let conflict = root.join("directory");
        fs::write(&existing, b"working").unwrap();
        fs::create_dir(&conflict).unwrap();

        {
            let mut installation = Installation::default();
            installation.write(&existing, b"replacement").unwrap();
            installation.write(&added, b"new").unwrap();
            assert!(installation.write(&conflict, b"invalid").is_err());
        }

        assert_eq!(fs::read(&existing).unwrap(), b"working");
        assert!(!added.exists());
        assert!(conflict.is_dir());
    }
}
