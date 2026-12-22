-- SPDX-License-Identifier: MIT
-- Copyright (C) 2026 Tsiry Sandratraina
-- |
-- | The release pipeline of rbd: toolchain, build, tests, tarball and GitHub
-- | release assets, as one FluentCI module. Every function runs host commands
-- | through FluentCI and composes the setup-rust and gh-artifacts modules.
module Main (toolchain, build, test, pack, createRelease, upload, checksums, ci, nixBuild) where

import Prelude

import Data.Array as Array
import Data.Either (either)
import Data.Foldable (for_)
import Data.Maybe (Maybe(..), fromMaybe, maybe)
import Data.String (Pattern(..), contains, drop, lastIndexOf, split, stripPrefix, trim)
import Effect (Effect)
import Effect.Exception (throw)
import FluentCI.Flow as Flow
import FluentCI.Modules.GhArtifacts as Gh
import FluentCI.Modules.SetupCachix as Cachix
import FluentCI.Modules.SetupDeterminateNix as Nix
import FluentCI.Modules.SetupRust as Rust
import FluentCI.Plugin as P

-- | Cargo features of a release build.
features :: String
features = "s3,postgres,webtransport"

-- | Run one command in the project and return its standard output.
command :: String -> Array String -> Effect String
command name argv = Flow.run (Flow.pipeline name # Flow.exec argv)

-- | Run one command in a directory of the project.
commandIn :: String -> String -> Array String -> Effect String
commandIn name dir argv = Flow.run (Flow.pipeline name # Flow.workdir dir # Flow.exec argv)

-- | The target triple to build: the given one, else the host's from rustc.
resolveTarget :: Maybe String -> Effect String
resolveTarget (Just target) = pure target
resolveTarget Nothing = do
  out <- command "host-target" [ "rustc", "-vV" ]
  case Array.head (Array.mapMaybe (stripPrefix (Pattern "host: ")) (lines out)) of
    Just host -> pure (trim host)
    Nothing -> throw "rustc -vV did not report its host target"

-- | The crate's version, from cargo pkgid (path+file:///…/rbd#0.1.0 or …#rbd@0.1.0).
crateVersion :: Effect String
crateVersion = do
  out <- trim <$> command "crate-version" [ "cargo", "pkgid", "-p", "rbd" ]
  case lastIndexOf (Pattern "#") out of
    Just i -> pure (afterLast "@" (drop (i + 1) out))
    Nothing -> throw ("unexpected cargo pkgid output: " <> out)

-- | A release tag's version: the tag without its leading v.
versionOf :: String -> String
versionOf tag = fromMaybe tag (stripPrefix (Pattern "v") tag)

tarball :: String -> String -> String
tarball version target = "rbd-" <> version <> "-" <> target <> ".tar.gz"

lines :: String -> Array String
lines = split (Pattern "\n")

afterLast :: String -> String -> String
afterLast sep s = maybe s (\i -> drop (i + 1) s) (lastIndexOf (Pattern sep) s)

-- | Install the stable Rust toolchain through setup-rust and report it.
-- | @param target Target triple whose standard library to add, such as x86_64-apple-darwin.
toolchain :: { target :: Maybe String } -> Effect String
toolchain args = do
  result <- Flow.run
    ( Flow.pipeline "toolchain"
        # Rust.setup (Rust.setupArgs { toolchain = Just "stable", profile = Just "minimal", targets = args.target })
    )
  pure (result.tool <> " " <> result.version <> " (" <> result.binDir <> ")")

-- | Build rbd and rbd-wt in release mode with every storage feature.
-- | @param target Target triple to build for; the host's when omitted.
build :: { target :: Maybe String } -> Effect String
build args = do
  target <- resolveTarget args.target
  _ <- command "build" [ "cargo", "build", "--release", "--locked", "--features", features, "--target", target, "--bins" ]
  pure ("built rbd and rbd-wt for " <> target)

-- | Run the test suite.
-- | @param target Target triple whose build to test; the host's when omitted.
test :: { target :: Maybe String } -> Effect String
test args = do
  target <- resolveTarget args.target
  command "test" [ "cargo", "test", "--release", "--locked", "--features", features, "--target", target ]

-- | Pack rbd, rbd-wt, LICENSE and README into dist/rbd-<version>-<target>.tar.gz and return its path.
-- | @param target Target triple of the build to pack; the host's when omitted.
-- | @param version Version in the file name; the crate's when omitted.
pack :: { target :: Maybe String, version :: Maybe String } -> Effect String
pack args = do
  target <- resolveTarget args.target
  version <- maybe crateVersion pure args.version
  let
    name = "rbd-" <> version <> "-" <> target
    dir = "dist/" <> name
    bin = "target/" <> target <> "/release/"
  _ <- command "pack-clean" [ "rm", "-rf", dir ]
  _ <- command "pack-dir" [ "mkdir", "-p", dir ]
  _ <- command "pack-copy" [ "cp", bin <> "rbd", bin <> "rbd-wt", "LICENSE", "README.md", dir ]
  _ <- commandIn "pack-tar" "dist" [ "tar", "-czf", name <> ".tar.gz", name ]
  _ <- command "pack-tidy" [ "rm", "-rf", dir ]
  pure (dir <> ".tar.gz")

-- | A fresh run directory for one gh-artifacts call, which records the gh
-- | command's output there; the parent must exist.
runDir :: String -> Effect String
runDir name = do
  _ <- command "runs-dir" [ "mkdir", "-p", ".fluentci/runs" ]
  pure (".fluentci/runs/" <> name)

-- | Run the GitHub CLI with comma-separated arguments through gh-artifacts.
gh :: String -> String -> Effect Gh.RunResult
gh name arguments = do
  dir <- runDir name
  Flow.run (Flow.pipeline name # Gh.run ((Gh.runArgs { arguments }) { runDir = Just dir }))

-- | Create the GitHub release of a tag, with generated notes, unless it exists.
-- | A failed module step ends the run, so existence is read from gh's listing,
-- | which succeeds whether or not the release is there.
-- | @param tag Release tag, such as v0.1.0.
createRelease :: { tag :: String } -> Effect String
createRelease args = do
  listing <- command "release-list" [ "gh", "release", "list", "--json", "tagName", "--jq", ".[].tagName" ]
  if Array.elem args.tag (map trim (lines listing)) then pure ("release " <> args.tag <> " exists")
  else do
    _ <- gh "release-create" ("release,create," <> args.tag <> ",--title,rbd " <> args.tag <> ",--generate-notes")
    pure ("created release " <> args.tag)

-- | Upload a target's tarball to the release of a tag, replacing an earlier copy.
-- | @param tag Release tag, such as v0.1.0.
-- | @param target Target triple of the tarball; the host's when omitted.
upload :: { tag :: String, target :: Maybe String } -> Effect String
upload args = do
  target <- resolveTarget args.target
  let file = "dist/" <> tarball (versionOf args.tag) target
  dir <- runDir "upload"
  _ <- Flow.run
    ( Flow.pipeline "upload"
        # Gh.releaseUpload ((Gh.releaseUploadArgs { tag: args.tag, files: file }) { clobber = Just true, runDir = Just dir })
    )
  pure ("uploaded " <> file <> " to " <> args.tag)

-- | Download the release's tarballs, write their SHA-256 sums to SHA256SUMS and upload it.
-- | @param tag Release tag, such as v0.1.0.
checksums :: { tag :: String } -> Effect String
checksums args = do
  let dir = "dist/sums"
  _ <- command "sums-clean" [ "rm", "-rf", dir ]
  _ <- command "sums-dir" [ "mkdir", "-p", dir ]
  download <- runDir "sums-download"
  _ <- Flow.run
    ( Flow.pipeline "sums-download"
        # Gh.releaseDownload ((Gh.releaseDownloadArgs { tag: args.tag }) { pattern = Just "*.tar.gz", dir = Just dir, runDir = Just download })
    )
  listing <- commandIn "sums-list" dir [ "ls", "-1" ]
  let files = Array.filter (contains (Pattern ".tar.gz")) (Array.filter (_ /= "") (map trim (lines listing)))
  when (Array.null files) (throw ("no tarballs in release " <> args.tag))
  sums <- commandIn "sums" dir ([ "sha256sum" ] <> files)
  -- The one file this pipeline writes itself; the content is an argument, not shell text.
  _ <- command "sums-write" [ "sh", "-c", "printf '%s' \"$1\" > \"$2\"", "sh", sums, dir <> "/SHA256SUMS" ]
  uploadDir <- runDir "sums-upload"
  _ <- Flow.run
    ( Flow.pipeline "sums-upload"
        # Gh.releaseUpload ((Gh.releaseUploadArgs { tag: args.tag, files: dir <> "/SHA256SUMS" }) { clobber = Just true, runDir = Just uploadDir })
    )
  pure sums

-- | One release job for a target: toolchain, build, optional tests, tarball and upload.
-- | @param tag Release tag, such as v0.1.0.
-- | @param target Target triple to build, such as aarch64-apple-darwin.
-- | @param test Run the test suite before packing.
ci :: { tag :: String, target :: String, test :: Maybe Boolean } -> Effect String
ci args = do
  tool <- toolchain { target: Just args.target }
  _ <- build { target: Just args.target }
  when (fromMaybe false args.test) (void (test { target: Just args.target }))
  file <- pack { target: Just args.target, version: Just (versionOf args.tag) }
  _ <- upload { tag: args.tag, target: Just args.target }
  pure (tool <> "; " <> file <> " uploaded to " <> args.tag)

-- | An environment variable of the host, or a fallback when it is unset.
envOr :: String -> String -> Effect String
envOr key fallback = do
  present <- P.hasEnv key >>= either (throw <<< P.errorMessage) pure
  if present then P.getEnv key >>= either (throw <<< P.errorMessage) pure else pure fallback

-- | Install Determinate Nix, build the flake's default package with the
-- | committed lock file, and push the result to a Cachix cache when one is
-- | named and CACHIX_AUTH_TOKEN is set.
-- | @param cache Cachix cache to configure and push to; none when omitted.
nixBuild :: { cache :: Maybe String } -> Effect String
nixBuild args = do
  _ <- Flow.run
    ( Flow.pipeline "nix"
        # Nix.setup (Nix.setupArgs { sudo = Just true, trustedUsers = Just "runner", extraConf = Just "experimental-features = nix-command flakes" })
    )
  for_ args.cache \cache -> Flow.run (Flow.pipeline "cachix" # Cachix.setup (Cachix.setupArgs { cache = Just cache }))
  _ <- command "nix-build" [ "nix", "build", "--no-write-lock-file", "--print-build-logs", ".#default" ]
  built <- command "nix-result" [ "ls", "result/bin" ]
  token <- envOr "CACHIX_AUTH_TOKEN" ""
  pushed <- case args.cache of
    Just cache | trim token /= "" -> do
      _ <- command "cachix-push" [ "cachix", "push", cache, "./result" ]
      pure (", pushed to " <> cache)
    _ -> pure ""
  pure ("built " <> trim (split (Pattern "\n") built # Array.filter (_ /= "") # Array.intercalate " ") <> pushed)
