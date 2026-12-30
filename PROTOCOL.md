# MusicRemote protocol

One transport, two sides. The CLI writes a request file, posts a Darwin
notification, the tweak injected into SpringBoard picks it up, acts, writes a
response file and posts a second notification. No Mach services, no
entitlements, no extra libraries.

## Paths (on device)

    /var/mobile/Media/.musicremote/req.json      request, written by the CLI
    /var/mobile/Media/.musicremote/req.json.tmp  staging file for the rename
    /var/mobile/Media/.musicremote/res.json      response, written by the tweak
    /var/mobile/Media/.musicremote/lock          flock target, one call at a time

## Notifications

    com.saihgupr.musicremote.req    CLI -> tweak
    com.saihgupr.musicremote.res    tweak -> CLI

Post with `kCFNotificationDeliverImmediately`, no object, no userInfo.

## Request

```json
{"id":"0F3A...","action":"queueAlbum","args":{...}}
```

`id` is a 16-char hex string, unique per call. The tweak echoes it back so the
CLI can ignore a stale response from an earlier call.

### Actions

| action | args | notes |
|---|---|---|
| `status` | none | now playing snapshot |
| `snapshot` | none | full now playing state + up to 600 queue items (or radio station metadata) for handoff |
| `handoff` | `ids`/`pids`/`stationID`, `start`, `elapsed`, `play`, `shuffle`, `repeat` | apply transferred queue or radio station and player state |
| `play` / `pause` / `toggle` | none | |
| `next` / `prev` | none | |
| `queueByStore` | `ids`, `mode`, optional `albumID`/`country` | **preferred.** Apple Music catalog IDs, in play order, decimals as strings; `albumID` also shows that album's page |
| `queueByID` | `property`, `id`, `mode` | fallback when a track has no catalog ID; unreliable, see below |
| `queueAlbum` | `query`, `mode` | compatibility only |
| `queueArtist` | `query`, `mode` | compatibility only |
| `queueSong` | `query`, `artist`, `mode` | compatibility only |
| `openAlbum` | `id`, `country` | show an album's page in Music without touching playback |
| `search` | `query`, `limit` | tweak-side, sees only downloaded items |
| `library` | none | tweak-side counts, sees only downloaded items |
| `volume` | `value` | 0.0-1.0 |
| `seek` | `position` | jump the playing item to this many seconds |
| `love` | `on` | loved flag: `true` sets it, `false` clears it |

`mode`: `replace` (default, queues and starts playing), `append` (queues
without changing playback), `next` (inserts directly after the now playing
item, so it starts when the current track ends).

Queueing an album in `next` or `append` mode passes its collection ID as
`albumID` to `queueByStore`, so Music shows the album's page before its first
track plays. The tweak opens `https://music.apple.com/<country>/album/<id>`,
which navigates the app only: it does not change the queue or start playback.
The standalone `openAlbum` action does the same.

### Why store IDs

`MPMediaQuery` only enumerates downloaded items: 132 of 770 songs on the test
device. Predicate filters are ignored in a queue descriptor, so an album query
queues the whole visible library. `MPMusicPlayerStoreQueueDescriptor` with
catalog IDs plays local and cloud items alike and needs no library access.

The CLI resolves names against `MediaLibrary.sqlitedb`:

```sql
select coalesce(nullif(s.subscription_store_item_id,0), s.asset_store_item_id)
from item i join item_store s on s.item_pid = i.item_pid
where i.album_pid = ? and i.media_type = 8
order by i.disc_number, i.track_number;
```

If that returns nothing the CLI falls back to `queueByID`. Capped at 600 IDs
per request.

Persistent IDs in `queueByID` are 64-bit, so they travel as decimal strings and
negative SQLite values are reinterpreted as unsigned.

### Name resolution

Name commands (`find`, `artist`, `album`, `song`, `albumof`) resolve a subject
from the library first, and only when the library has no match fall back to
Apple's public iTunes Search API:

    /search?term=…&entity=song&attribute=artistTerm   artist mix (popular tracks)
    /search?term=…&entity=song&attribute=songTerm     song
    /search?term=…&entity=album&attribute=albumTerm   album
    /lookup?id=…&entity=song&limit=200                an album's running order

Every request carries `country=` from the device's locale (`MUSICREMOTE_COUNTRY`
overrides it) and `media=music`. Responses are cached in
`/var/mobile/Media/.musicremote/cat-<hash>.json`: 24 h for a hit, 1 h for an
empty answer, and a stale cache is used when the network or rate limit fails.
Playlists stay library-only: Apple Music account playlists need MusicKit, which
the CLI does not link.

A subject is what the user named (artist, album, song, playlist, genre) and the
play shape is what gets queued (`--play match` or `--play album`). `--play album`
(and the `albumof` verb) rewrites a song into the album it is on: the library
row for a library song, or the best catalogue album carrying that track for a
catalogue song, skipping various-artists sets and tribute albums and preferring
a studio album over compilations. Catalogue candidates are compared by match
score, then relevance position in Apple's results, then kind (artist, song,
album). `--dry-run` prints the resolved queue without sending it.

## Response

```json
{"id":"0F3A...","ok":true,"data":{...}}
{"id":"0F3A...","ok":false,"error":"no album matched \"kind of blu\""}
```

`status` data:

```json
{"state":"playing","title":"So What","artist":"Miles Davis",
 "album":"Kind of Blue","index":1,"total":5,
 "elapsed":12.4,"duration":545.0,"shuffle":"off","repeat":"none",
 "albumID":"1421350079176516109","albumArtistID":"4273702906016223495",
 "trackID":"5481794911435167","storeID":"1440857781","disc":1,"track":1}
```

The ID fields are decimal strings. The CLI uses them for the current-item
commands, so it can queue the right album without matching on names. `albumID`
is the album of the now-playing item, `albumArtistID` its album artist,
`trackID` the item itself. `storeID` is the catalogue ID, present even for a
track that is not in the library; that is what the album lookup uses.

### Current-item queueing

The CLI turns a `status` response into one of these (`current` still works as
an alias for `queue`):

- `queue album` inserts the whole album after the current track, in album
  order, with the playing track left out.
- `queue album --rest` appends only the tracks after the current one, at the
  end of the queue (mode `append`).
- `queue album --next` is the default, same as the first.
- `queue album --append` appends the whole album, playback untouched.
- `queue album --from-start` replaces the queue, starting at track 1.
- `queue artist` inserts the album artist's other tracks after the current
  song.
- `queue artist --next` is the default, same as the one above.
- `queue artist --append` appends them instead.

For albums, the playing track's store ID is looked up against Apple's public
iTunes API and the album's full running order replaces the library list, so a
partly added album still plays end to end. The library list is the fallback
when the lookup fails. `queue artist` (the playing artist's other tracks) stays
library-only. `queueByStore` remains the only transport.

`queueByStore` data adds `queued`, `mode`, and the same status fields.
`queueByID` adds `mode` and `id` but no `queued`.
`search` data: `{"count":3,"items":[{"title":..,"artist":..,"album":..}]}`

Queueing always sets shuffle off, so an album plays in its own order.

The CLI keeps the now playing track out of any album or artist queue it sends
with `next` or `append`, so the current song is never queued behind itself.
That also covers the case of queueing the album whose first track is playing.

## Rules

- Write `*.tmp`, then rename over the real name. Never partially write.
- The tweak unlinks `req.json` before acting, so a duplicate notification
  cannot replay a command.
- CLI polls `res.json` every 50 ms, gives up after 8 s (the first call after
  Music starts can take about 5 s), then reports that SpringBoard did not
  answer.
- One request in flight at a time. The CLI holds the lock file.
- Name matching lives in the CLI, against the database (and, for a miss,
  Apple's catalogue). The tweak's query actions exist only for compatibility.
