# <sup><img src="images/Icon.png" width="48" height="48" align="middle" alt="MusicRemote" /></sup> MusicRemote

Drive the iOS Music app from the command line: queue an album or an artist,
play, pause, skip, and report what is playing.

Two pieces, one package:

- `MusicRemote.dylib` is injected into SpringBoard. It listens for a Darwin
  notification, reads a request file, talks to `MPMusicPlayerController`'s
  system player (which is Music.app), and writes a response file.
- `musicremote` is a small CLI on the device that resolves names against the
  iTunes library database, falling back to Apple Music's catalogue when the
  library has no match, and sends the request.

<p>
  <img src="images/addon-1.png" width="240" alt="MusicRemote RemoteCompanion add-on settings" />
  <img src="images/addon-2.jpg" width="240" alt="MusicRemote RemoteCompanion add-on actions" />
  <img src="images/cli.png" width="560" alt="musicremote CLI" />
</p>

## Why it is built this way

Inside Music.app the public player API deadlocks: it is the system player's
owner, so a call from its own main thread waits on itself. SpringBoard is a
separate process, always running, and drives Music.app the way a normal app
would.

`MPMediaQuery` only enumerates downloaded tracks (132 of 770 on this phone) and
ignores predicate filters in queue descriptors, so name lookup happens in the
CLI against `MediaLibrary.sqlitedb`, and playback is queued by Apple Music
catalog IDs (`subscription_store_item_id`). That plays cloud items too.

## Requirements

- Jailbroken rootless iOS 15+ device with ElleKit injection (tested on iOS 15 with Dopamine; iOS 16+ is untested — testers welcome, please open an issue with your iOS version and results, especially for `love` and queue commands)
- Theos at `/opt/theos` to build
- RemoteCompanion installed if you want `rc music`

## Install

Download the `.deb` from [Releases](https://github.com/saihgupr/musicremote/releases) and install it with Sileo, Zebra, Filza, or over SSH:

```sh
sudo dpkg -i com.saihgupr.musicremote_1.0.0_iphoneos-arm64.deb
sudo killall -9 SpringBoard
```

## Build from source

```sh
THEOS=/opt/theos make package
RC_PASSWORD='<mobile password>' ./deploy.sh iphone
RC_PASSWORD='<mobile password>' ./deploy.sh ipad
```

`musicremote` installs into `/usr/bin` (on the device, `/var/jb/usr/bin`), the
same directory as `rc`. That keeps it on the default PATH, so a bare
`musicremote` works from non-login shells like Keyboard Maestro's SSH action.

`deploy.sh` installs the newest `.deb`, removes any old copy from
`/usr/local/bin`, and resprings SpringBoard so the dylib loads.

## Usage

On the device over ssh:

```sh
musicremote status
musicremote play | pause | toggle | next | prev
musicremote album Samorost 3
musicremote album "Best of Martin Denny's Exotica" --append
musicremote artist "Rabih Abou-Khalil"
musicremote song "Remembering Machghara"
musicremote song Fertilizer --artist Frank Ocean
musicremote song Paranoid Android --album OK Computer
musicremote find "Scott Joplin"        # artist, album, song or playlist, best match
musicremote find "Kind of Blue"        # the album, from the catalogue if not in the library
musicremote find "The Entertainer" --as song --play album
musicremote albumof "The Entertainer"  # the whole album that song is on
musicremote queue album                 # the playing album, plays next
musicremote queue album --rest          # only the tracks after this one, at the end
musicremote queue album --append        # the playing album, at the end
musicremote queue album --from-start    # replace the queue, from track 1
musicremote queue artist                # this artist's other tracks, next
musicremote queue artist --append       # at the end
musicremote search "samorost" --limit 5
musicremote library
musicremote state                       # one word, for scripts and conditions
musicremote wait playing                # block until the player is playing
musicremote seek 90                     # jump to 1:30 in the playing song
musicremote count songs                 # or albums, artists
musicremote love                        # love the playing song
musicremote love off                    # take it back
musicremote love toggle                 # flip it
musicremote love status                 # loved or not loved
musicremote transfer [target]           # hand off song, queue, position & state
musicremote pull [source]               # pull playback from another device
musicremote --json status
```

## RemoteCompanion add-on

[RemoteCompanion](https://github.com/saihgupr/remotecompanion) can run the CLI
through a built-in add-on that ships in this package. No changes to
RemoteCompanion are needed: `layout/Library/RemoteCompanion/AddOns/music.json`
installs to `/var/jb/Library/RemoteCompanion/AddOns/`, and RemoteCompanion picks
it up without a respring. `rc addons` lists it as `MusicRemote (music)`.

The add-on focuses on quick button actions—play, pause, play/pause, next,
previous, queue/append artist or album, love the playing song, transfer
playback, and pull playback—while leaving name queues, search, library counts,
and volume to the CLI:

```sh
rc music playpause
rc music queue artist
rc music queue album
rc music append album
rc music love
rc music transfer
rc music pull
```

It also exposes a player state condition (`Playing` / `Paused` / `Stopped`) for
automations (`rc addons check addon:music:state`), and **Settings > Add-ons >
MusicRemote** configures the transfer target, overlap delay, start sync, and
paused behavior.

`transfer` and `pull` use the **Transfer Target** configured in RemoteCompanion
(Settings > Add-ons > MusicRemote, defaulting to `Auto` which selects the first
iOS device in RemoteCompanion's SSH Hosts or Remote RC Clients). Both pass the
current track, queue (up to 600 items), playback position, shuffle/repeat modes,
and play/pause state. When the source device is playing, it keeps playing until
the receiving device reports that it is actually playing (up to 8 seconds), then
measures both positions and seeks the target to where the source is before it
pauses, so a slow Music launch does not leave the target behind. After the pause
it closes any remaining gap. **Handoff Overlap** adds an optional extra hold
after the target starts (0 by default). **Sync Adjustment** shifts the position
the receiving device starts at before that alignment runs, so it is normally
left at 0; it applies when the transfer starts playback and can be overridden
per call with `--sync <sec>` (from -5 to 5). Target devices
with only a Remote RC Client (no SSH Host) can't report playback state, so they
keep a short timed wait instead. Such clients need their Web UI enabled and, if
an API token is set, that token saved on the client; `pull` requires SSH access
to the source device.

Quotes are optional. All words after the subcommand form the query, so
`album Kind of Blue` and `album "Kind of Blue"` are the same.

When several songs share a title, `song` picks a released track over an
uploaded copy (a demo or bootleg, for example), then the one from the bigger
album. `--artist` and `--album` narrow the choice; both match part of a name,
so `--album MD115` finds "MINIDISCS [HACKED] - MD115".

`queue album` queues the whole album in album order, leaving the playing song
out so nothing is heard twice, and starts it when the current song ends.
`--rest` is the narrower one: only the tracks after the current song, added
at the end of the queue.
`--append` puts the album at the end instead, and `--from-start` replaces the
queue and starts at track 1.

Queueing an album without starting it (`queue album`, or an album command with
`--append` or `--next`) also opens that album's page in Music. The page is a
deep link, so it only navigates the app: playback and the queue stay as they
are, and the album page is open before its first track starts.

An album is resolved through Apple's public iTunes lookup, not just the local
library, so an album with only a few songs added still plays end to end. That
needs network; without it the library's own tracks are used.

Names that are not in the library at all are looked up in Apple Music's
catalogue through the same public iTunes API, so `find "Scott Joplin"`,
`album "Kind of Blue"` and `song "Yesterday"` play even when nothing of that
artist, album or song was added to the library. The library always wins when
it has a match, `--source library` keeps `find` library-only, and playlists
stay library-only (Apple Music account playlists need MusicKit).

`find` picks the best match across artist, album, song, playlist and genre;
`--as artist|album|song` narrows the kind. `--play album` (or the `albumof`
verb, "Song's Album" in the add-on) plays the whole album a song is on: the
library album for a library song, or for a catalogue song the album that
carries it, skipping various-artists sets and tribute albums and preferring a
studio album over compilations. `--dry-run` prints the resolved queue without
sending it. Catalogue lookups are cached in `/var/mobile/Media/.musicremote/`
for 24 hours (an hour for a miss), so a repeat is instant and works offline
after the first hit.

## Limits

- 600 tracks per request (the wire body is built dynamically).
- `status` right after a queue change can be one step stale; the player
  transitions asynchronously, ask again a second later.
- Track matching is ASCII-folded. `brucke` does not find `Brücke`.
- Catalogue fallback needs network (and an Apple Music subscription to play
  catalogue-only tracks); a cached result still works offline.
- The tweak's own `queueAlbum` / `queueArtist` / `queueByID` actions remain for
  compatibility but only see downloaded items. Do not use them.

## Debugging

The tweak writes three files next to the protocol files:

- `/var/mobile/Media/.musicremote/loaded.txt` - the dylib loaded
- `/var/mobile/Media/.musicremote/notified.txt` - a notification arrived
- `/var/mobile/Media/.musicremote/trace.log` - per-request steps

If `notified.txt` updates but `trace.log` does not, the process is stuck. If
neither updates, SpringBoard does not have the dylib: respring.


## Contributing

Contributions are welcome! Fork the repository, create a feature branch off `develop`, and open a pull request against `develop`. Please do not open pull requests against `main`: it only receives changes that have been tested on `develop` first, so PRs to `main` will be asked to retarget.

## Support & Feedback

If you encounter any issues, bugs, or have feature requests, please [open an issue on GitHub](https://github.com/saihgupr/musicremote/issues).

MusicRemote is open-source and free. If you find it useful, consider giving it a star on GitHub or making a donation to support development!

[![ko-fi](https://ko-fi.com/img/githubbutton_sm.svg)](https://ko-fi.com/saihgupr)
