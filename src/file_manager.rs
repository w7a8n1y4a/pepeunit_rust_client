use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Seek, Write},
    path::{Component, Path, PathBuf},
};

use flate2::{Decompress, FlushDecompress, Status};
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
    let mut compressed = BufReader::new(File::open(source)?);
    let mut archive = tempfile::tempfile()?;
    let mut decoder = Decompress::new(true);
    let mut buffer = vec![0; 64 * 1024];
    loop {
        let input = compressed.fill_buf()?;
        let read_before = decoder.total_in();
        let written_before = decoder.total_out();
        let status = decoder
            .decompress(input, &mut buffer, FlushDecompress::None)
            .map_err(|_| Error::Firmware("Invalid zlib stream"))?;
        let consumed = (decoder.total_in() - read_before) as usize;
        let written = (decoder.total_out() - written_before) as usize;
        archive.write_all(&buffer[..written])?;
        compressed.consume(consumed);
        if status == Status::StreamEnd {
            break;
        }
        if consumed == 0 && written == 0 {
            return Err(Error::Firmware("Incomplete zlib stream"));
        }
    }

    archive.rewind()?;
    for entry in tar::Archive::new(&mut archive).entries()? {
        let entry = entry?;
        let path = entry.path()?;
        if !path
            .components()
            .all(|part| matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return Err(Error::Firmware(
                "Archive entry is outside the installation directory",
            ));
        }
        let kind = entry.header().entry_type();
        if kind.is_symlink() || kind.is_hard_link() {
            let target = entry
                .link_name()?
                .ok_or(Error::Firmware("Archive link has no target"))?;
            let parent = if kind.is_symlink() {
                path.parent().unwrap_or(Path::new(""))
            } else {
                Path::new("")
            };
            check_link(parent, &target)?;
        } else if !(kind.is_dir() || kind.is_file() || kind.is_contiguous() || kind.is_gnu_sparse())
        {
            return Err(Error::Firmware("Unsupported firmware archive entry type"));
        }
    }
    archive.rewind()?;
    tar::Archive::new(archive).unpack(destination)?;
    Ok(())
}

fn check_link(parent: &Path, target: &Path) -> Result<()> {
    let mut depth = parent
        .components()
        .filter(|part| matches!(part, Component::Normal(_)))
        .count();
    for part in target.components() {
        match part {
            Component::CurDir => {}
            Component::Normal(_) => depth += 1,
            Component::ParentDir if depth > 0 => depth -= 1,
            _ => {
                return Err(Error::Firmware(
                    "Archive link points outside the installation directory",
                ));
            }
        }
    }
    Ok(())
}

pub fn copy_directory_contents(
    source: impl AsRef<Path>,
    destination: impl AsRef<Path>,
) -> Result<()> {
    let source = fs::canonicalize(source)?;
    let destination = destination.as_ref();
    fs::create_dir_all(destination)?;
    let destination = fs::canonicalize(destination)?;
    if destination.starts_with(&source) {
        return Err(Error::Firmware("Cannot copy a directory into itself"));
    }
    copy_contents(&source, &destination, &source, &mut vec![source.clone()])
}

fn copy_contents(
    source: &Path,
    destination: &Path,
    root: &Path,
    ancestors: &mut Vec<PathBuf>,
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
            ensure_copy_directory(&target)?;
            ancestors.push(source.clone());
            copy_contents(&source, &target, root, ancestors)?;
            ancestors.pop();
        } else if metadata.is_file() {
            let temporary = NamedTempFile::new_in(destination)?;
            fs::copy(source, temporary.path())?;
            temporary.persist(target).map_err(|error| error.error)?;
        } else {
            return Err(Error::Firmware(
                "Installation requires regular files or directories",
            ));
        }
    }
    Ok(())
}

fn ensure_copy_directory(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => Err(Error::Firmware("Installation path is not a directory")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(fs::create_dir(path)?),
        Err(error) => Err(error.into()),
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
