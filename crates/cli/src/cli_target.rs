//! What a command's TARGET may name. Every command has to choose one of two
//! types: [`WholeFs`], refused by the argument parser when it names a subtree
//! (`quota set myfs:/sub 10G` capped the whole file system, `leave myfs:/sub`
//! made the node leave), or [`FsPath`]. Nothing else resolves
//! ([`RawTarget`]), so a new command cannot take a plain `String`.

use crate::target;
use clap::builder::{StringValueParser, TypedValueParser, ValueParserFactory};
use clap::error::ErrorKind;

/// A TARGET as typed, not looked up yet.
pub(crate) trait RawTarget {
    fn raw(&self) -> &str;
}

/// A whole file system: `myfs`, or `/` with `--state-dir` or `--s3`. `myfs:/`
/// is `myfs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WholeFs(String);

/// A file system, a directory or snapshot in it (`myfs:/dir`), or with
/// `--state-dir` a literal path or selector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FsPath(pub(crate) String);

impl RawTarget for WholeFs {
    fn raw(&self) -> &str {
        &self.0
    }
}

impl RawTarget for FsPath {
    fn raw(&self) -> &str {
        &self.0
    }
}

impl From<String> for FsPath {
    fn from(raw: String) -> FsPath {
        FsPath(raw)
    }
}

#[derive(Clone)]
pub(crate) struct WholeFsParser;

impl ValueParserFactory for WholeFs {
    type Parser = WholeFsParser;
    fn value_parser() -> WholeFsParser {
        WholeFsParser
    }
}

impl TypedValueParser for WholeFsParser {
    type Value = WholeFs;

    fn parse_ref(
        &self,
        cmd: &clap::Command,
        arg: Option<&clap::Arg>,
        value: &std::ffi::OsStr,
    ) -> Result<WholeFs, clap::Error> {
        let raw = StringValueParser::new().parse_ref(cmd, arg, value)?;
        let (whole, subtree) = match target::split_name(&raw) {
            Some((name, path)) => (name, path),
            None => ("/".to_string(), Some(raw)),
        };
        let Some(subtree) = subtree.filter(|path| path != "/") else {
            return Ok(WholeFs(whole));
        };
        let this = cmd.get_bin_name().unwrap_or(cmd.get_name());
        // The command's own option for one directory, if it has one.
        let option = cmd
            .get_arguments()
            .filter_map(|a| a.get_long())
            .find(|long| ["subtree", "path"].contains(long));
        let directory = match option {
            Some(long) => format!("For that directory only: `{whole} --{long} {subtree}`."),
            None => "It is not available for a directory.".to_string(),
        };
        Err(clap::Error::raw(
            ErrorKind::ValueValidation,
            format!(
                "`{this}` acts on the whole file system, not only on {subtree}. For the \
                 whole file system give `{whole}`. {directory} Nothing was done.\n"
            ),
        )
        .with_cmd(cmd))
    }
}
