// MusicRemote v0.1. A JSON bridge injected into Music.app. It reads one
// request file, drives MPMusicPlayerController's system player, and writes
// one response file. Darwin notifications signal both directions. The wire
// contract (paths, actions, response fields) lives in PROTOCOL.md. MediaPlayer
// only; the one private call is MPMediaLibrary's liked-state setter, since the
// SDK has no public way to set it.

#import <Foundation/Foundation.h>
#import <UIKit/UIKit.h>
#import <MediaPlayer/MediaPlayer.h>
#import <dlfcn.h>
#import <stdio.h>
#import <unistd.h>

static NSString *const kMusicRemoteDirectory = @"/var/mobile/Media/.musicremote";
static NSString *const kMusicRemoteRequestPath = @"/var/mobile/Media/.musicremote/req.json";
static NSString *const kMusicRemoteResponsePath = @"/var/mobile/Media/.musicremote/res.json";
static NSString *const kMusicRemoteRequestNote = @"com.saihgupr.musicremote.req";
static NSString *const kMusicRemoteResponseNote = @"com.saihgupr.musicremote.res";

// Not in the iOS 16 SDK headers, but present on iOS 15. The
// respondsToSelector() checks below keep a missing one from crashing.
@interface MPMusicPlayerController (MusicRemoteLegacy)
@property (nonatomic, readonly) NSUInteger numberOfItems;
@property (nonatomic, readonly) NSTimeInterval playbackDuration;
- (nullable MPMediaItem *)nowPlayingItemAtIndex:(NSUInteger)index;
@end

@interface MPMediaLibrary (MusicRemoteLegacy)
// No public API sets the loved flag; this is the private model-layer setter the
// Music app itself goes through. Guarded by respondsToSelector before use.
- (void)setValues:(NSArray *)values forProperties:(NSArray *)properties
    forItemPersistentIDs:(NSArray *)persistentIDs;
@end

// Lowercase, fold diacritics and width, collapse whitespace, trim.
static NSString *MRNormalize(NSString *text) {
    if (text == nil) return @"";
    NSString *lowered = [[text stringByFoldingWithOptions:(NSDiacriticInsensitiveSearch | NSWidthInsensitiveSearch) locale:nil] lowercaseString];
    NSArray<NSString *> *words = [lowered componentsSeparatedByCharactersInSet:
                                  [NSCharacterSet whitespaceAndNewlineCharacterSet]];
    NSMutableArray<NSString *> *kept = [NSMutableArray array];
    for (NSString *word in words) {
        if (word.length > 0) [kept addObject:word];
    }
    return [kept componentsJoinedByString:@" "];
}
static BOOL MRIsExact(NSString *text, NSString *query) {
    return [MRNormalize(text) isEqualToString:MRNormalize(query)];
}
static BOOL MRContains(NSString *text, NSString *query) {
    if (MRNormalize(query).length == 0) return NO;
    return [MRNormalize(text) rangeOfString:MRNormalize(query)].location != NSNotFound;
}
static NSString *MRItemString(MPMediaItem *item, NSString *property) {
    id value = [item valueForProperty:property];
    return [value isKindOfClass:[NSString class]] ? value : @"";
}
// Persistent IDs are 64-bit and would lose precision in JSON numbers.
static NSString *MRIDString(MPMediaItem *item, NSString *property) {
    id value = [item valueForProperty:property];
    if (![value isKindOfClass:[NSNumber class]]) return @"";
    return [NSString stringWithFormat:@"%llu", (unsigned long long)[value unsignedLongLongValue]];
}
static NSString *MRStringArgument(NSDictionary *args, NSString *key) {
    id value = args[key];
    return [value isKindOfClass:[NSString class]] ? value : nil;
}
static NSString *MRQueryArgument(NSDictionary *args) {
    NSString *query = MRStringArgument(args, @"query");
    if (MRNormalize(query).length == 0) {
        @throw [NSException exceptionWithName:@"MusicRemoteError" reason:@"missing \"query\"" userInfo:nil];
    }
    return query;
}
static NSString *MRModeArgument(NSDictionary *args) {
    NSString *mode = MRStringArgument(args, @"mode");
    return mode.length > 0 ? mode : @"replace";
}
static void MRFail(NSString *format, ...) {
    va_list arguments;
    va_start(arguments, format);
    NSString *reason = [[NSString alloc] initWithFormat:format arguments:arguments];
    va_end(arguments);
    @throw [NSException exceptionWithName:@"MusicRemoteError" reason:reason userInfo:nil];
}
static void MREnsureDirectory(void) {
    NSError *error = nil;
    BOOL created = [[NSFileManager defaultManager] createDirectoryAtPath:kMusicRemoteDirectory
                                             withIntermediateDirectories:YES attributes:nil error:&error];
    if (!created) NSLog(@"[MusicRemote] cannot create %@: %@", kMusicRemoteDirectory, error.localizedDescription);
}
static NSString *MRStateString(MPMusicPlaybackState state) {    switch (state) {
        case MPMusicPlaybackStatePlaying: return @"playing";
        case MPMusicPlaybackStatePaused: return @"paused";
        case MPMusicPlaybackStateStopped: return @"stopped";
        case MPMusicPlaybackStateInterrupted: return @"interrupted";
        case MPMusicPlaybackStateSeekingForward:
        case MPMusicPlaybackStateSeekingBackward: return @"seeking";
        default: return @"unknown";
    }
}
static NSString *MRAlbumTitleForCollection(MPMediaItemCollection *collection) {
    MPMediaItem *item = collection.representativeItem ?: collection.items.firstObject;
    return item ? MRItemString(item, MPMediaItemPropertyAlbumTitle) : @"";
}
static NSArray<NSString *> *MRFirstUniqueTitles(NSArray<NSString *> *titles, NSUInteger limit) {
    NSMutableArray<NSString *> *result = [NSMutableArray array];
    NSMutableSet<NSString *> *seen = [NSMutableSet set];
    for (NSString *title in titles) {
        NSString *key = MRNormalize(title);
        if (key.length == 0 || [seen containsObject:key]) continue;
        [seen addObject:key];
        [result addObject:title];
        if (result.count >= limit) break;
    }
    return result;
}
// For the "no album matched" error. Falls back to a songs query when the
// albums query is empty, which happens with local-only libraries.
static NSArray<NSString *> *MRNearbyAlbumTitles(NSArray<NSString *> *titles) {
    NSMutableArray<NSString *> *source = [titles mutableCopy];
    if (source.count == 0) {
        for (MPMediaItem *song in [MPMediaQuery songsQuery].items ?: @[]) {
            [source addObject:MRItemString(song, MPMediaItemPropertyAlbumTitle)];
            if (source.count >= 30) break;
        }
    }
    return MRFirstUniqueTitles(source, 3);
}
static NSArray<MPMediaItem *> *MRSortedSongs(NSArray<MPMediaItem *> *songs) {
    return [songs sortedArrayUsingComparator:^NSComparisonResult(MPMediaItem *a, MPMediaItem *b) {
        NSComparisonResult order = [MRItemString(a, MPMediaItemPropertyAlbumTitle)
            localizedCaseInsensitiveCompare:MRItemString(b, MPMediaItemPropertyAlbumTitle)];
        if (order != NSOrderedSame) return order;
        if (a.discNumber != b.discNumber) {
            return a.discNumber < b.discNumber ? NSOrderedAscending : NSOrderedDescending;
        }
        if (a.albumTrackNumber != b.albumTrackNumber) {
            return a.albumTrackNumber < b.albumTrackNumber ? NSOrderedAscending : NSOrderedDescending;
        }
        return NSOrderedSame;
    }];
}
// MPMusicShuffleModeOff is 1, which reads like "on" in raw JSON, so name it.
static NSString *MRShuffleString(MPMusicShuffleMode mode) {
    switch (mode) {
        case MPMusicShuffleModeOff: return @"off";
        case MPMusicShuffleModeSongs: return @"songs";
        case MPMusicShuffleModeAlbums: return @"albums";
        default: return @"default";
    }
}
static MPMusicShuffleMode MRShuffleModeFromString(NSString *text) {
    if ([text isEqualToString:@"songs"]) return MPMusicShuffleModeSongs;
    if ([text isEqualToString:@"albums"]) return MPMusicShuffleModeAlbums;
    if ([text isEqualToString:@"off"]) return MPMusicShuffleModeOff;
    return MPMusicShuffleModeDefault;
}
static NSString *MRRepeatString(MPMusicRepeatMode mode) {
    switch (mode) {
        case MPMusicRepeatModeNone: return @"none";
        case MPMusicRepeatModeOne: return @"one";
        case MPMusicRepeatModeAll: return @"all";
        default: return @"default";
    }
}
static MPMusicRepeatMode MRRepeatModeFromString(NSString *text) {
    if ([text isEqualToString:@"one"]) return MPMusicRepeatModeOne;
    if ([text isEqualToString:@"all"]) return MPMusicRepeatModeAll;
    if ([text isEqualToString:@"none"]) return MPMusicRepeatModeNone;
    return MPMusicRepeatModeDefault;
}

static NSString *MRRemoteCompanionConfigPath(void) {
    NSString *legacyPath = @"/var/mobile/Documents/rc_triggers.plist";
    NSString *newPath = @"/var/mobile/Documents/RemoteCompanion/rc_triggers.plist";
    NSString *markerPath = @"/var/mobile/Documents/RemoteCompanion/.migration-v1-complete";
    NSString *version = [NSString stringWithContentsOfFile:markerPath encoding:NSUTF8StringEncoding error:nil];
    BOOL migrationComplete = [version isEqualToString:@"1\n"] || [version isEqualToString:@"1"];
    NSArray<NSString *> *paths = migrationComplete ? @[newPath, legacyPath] : @[legacyPath, newPath];
    NSFileManager *fm = [NSFileManager defaultManager];
    for (NSString *path in paths) if ([fm fileExistsAtPath:path]) return path;
    return paths.firstObject;
}

static void MRRefreshTargetsFile(void) {
    static NSDate *lastPlistMTime = nil;
    static NSString *lastPlistPath = nil;
    static BOOL sawMissingPlist = NO;
    NSString *plistPath = MRRemoteCompanionConfigPath();
    NSString *outPath = [kMusicRemoteDirectory stringByAppendingPathComponent:@"targets.json"];
    NSFileManager *fm = [NSFileManager defaultManager];
    NSDictionary *attrs = [fm attributesOfItemAtPath:plistPath error:nil];
    NSDate *mtime = attrs[NSFileModificationDate];
    if (mtime == nil) {
        if (sawMissingPlist && [plistPath isEqualToString:lastPlistPath] && [fm fileExistsAtPath:outPath]) return;
    } else if (lastPlistMTime != nil && [plistPath isEqualToString:lastPlistPath] && [mtime isEqualToDate:lastPlistMTime] && [fm fileExistsAtPath:outPath]) {
        return;
    }

    NSMutableArray<NSString *> *targets = [NSMutableArray array];
    NSMutableSet<NSString *> *seen = [NSMutableSet set];
    void (^addTarget)(NSString *) = ^(NSString *name) {
        if (![name isKindOfClass:[NSString class]]) return;
        NSString *trimmed = [name stringByTrimmingCharactersInSet:[NSCharacterSet whitespaceAndNewlineCharacterSet]];
        if (trimmed.length == 0) return;
        NSString *key = trimmed.lowercaseString;
        if ([seen containsObject:key]) return;
        [seen addObject:key];
        [targets addObject:trimmed];
    };

    NSDictionary *cfg = [NSDictionary dictionaryWithContentsOfFile:plistPath];
    if ([cfg isKindOfClass:[NSDictionary class]]) {
        NSArray *sshHosts = [cfg[@"sshHosts"] isKindOfClass:[NSArray class]] ? cfg[@"sshHosts"] : @[];
        NSArray *rcClients = [cfg[@"rcClients"] isKindOfClass:[NSArray class]] ? cfg[@"rcClients"] : @[];
        // Prefer mobile/iOS SSH hosts and Remote RC clients at the top of the picker.
        for (NSDictionary *h in sshHosts) {
            if (![h isKindOfClass:[NSDictionary class]]) continue;
            NSString *user = [h[@"user"] isKindOfClass:[NSString class]] ? h[@"user"] : @"";
            if ([user.lowercaseString isEqualToString:@"mobile"]) {
                addTarget(h[@"name"] ?: h[@"host"]);
            }
        }
        for (NSDictionary *c in rcClients) {
            if (![c isKindOfClass:[NSDictionary class]]) continue;
            addTarget(c[@"name"] ?: c[@"host"]);
        }
        for (NSDictionary *h in sshHosts) {
            if (![h isKindOfClass:[NSDictionary class]]) continue;
            addTarget(h[@"name"] ?: h[@"host"]);
        }
    }

    NSData *json = [NSJSONSerialization dataWithJSONObject:targets options:0 error:nil];
    if (json != nil) {
        MREnsureDirectory();
        NSString *tmp = [outPath stringByAppendingString:@".tmp"];
        if ([json writeToFile:tmp atomically:NO]) {
            if (rename(tmp.fileSystemRepresentation, outPath.fileSystemRepresentation) != 0) {
                unlink(tmp.fileSystemRepresentation);
            } else {
                lastPlistMTime = mtime;
                lastPlistPath = plistPath;
                sawMissingPlist = (mtime == nil);
            }
        }
    }
}

static NSDictionary *MRStatusDict(void) {
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    MPMediaItem *item = player.nowPlayingItem;
    NSMutableDictionary *data = [NSMutableDictionary dictionary];
    data[@"state"] = MRStateString(player.playbackState);
    data[@"shuffle"] = MRShuffleString(player.shuffleMode);
    data[@"repeat"] = MRRepeatString(player.repeatMode);
    data[@"title"] = item ? MRItemString(item, MPMediaItemPropertyTitle) : @"";
    data[@"artist"] = item ? MRItemString(item, MPMediaItemPropertyArtist) : @"";
    data[@"album"] = item ? MRItemString(item, MPMediaItemPropertyAlbumTitle) : @"";
    // Catalogue-only tracks have no library persistent IDs, but they do carry
    // a store ID, which is what the album lookup needs.
    data[@"storeID"] = item ? MRItemString(item, MPMediaItemPropertyPlaybackStoreID) : @"";
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
    NSUInteger index = player.indexOfNowPlayingItem;
    NSUInteger total = [player respondsToSelector:@selector(numberOfItems)] ? player.numberOfItems : 0;
    NSTimeInterval duration = item ? item.playbackDuration : 0.0;
    NSTimeInterval elapsed = player.currentPlaybackTime;
    if (elapsed < 0 || isnan(elapsed) || isinf(elapsed)) elapsed = 0.0;
    data[@"elapsed"] = @(elapsed);
    data[@"index"] = @(index == NSNotFound ? -1 : (NSInteger)index);
    data[@"total"] = @(total);
    data[@"duration"] = @(duration);
#pragma clang diagnostic pop
    // 64-bit IDs travel as strings so JSON never rounds them.
    if (item != nil) {
        data[@"albumID"] = MRIDString(item, MPMediaItemPropertyAlbumPersistentID);
        data[@"albumArtistID"] = MRIDString(item, MPMediaItemPropertyAlbumArtistPersistentID);
        data[@"trackID"] = MRIDString(item, MPMediaItemPropertyPersistentID);
        data[@"disc"] = @(item.discNumber);
        data[@"track"] = @(item.albumTrackNumber);
    }
    return data;
}

typedef void (*MRGetNowPlayingInfoFn)(dispatch_queue_t queue, void (^completion)(CFDictionaryRef info));
typedef void *(*MRQueueCreateFn)(CFAllocatorRef allocator, int type);
typedef void (*MRQueueDestroyFn)(void *queue);
typedef void (*MRQueueSetIntFn)(void *queue, int value);
typedef void (*MRQueueSetInt64Fn)(void *queue, int64_t value);
typedef void (*MRQueueSetStrFn)(void *queue, CFStringRef value);
typedef void (*MRQueueSetBoolFn)(void *queue, Boolean value);
typedef void (*MRSetSystemQueueFn)(void *queue, dispatch_queue_t completionQueue, void (^completion)(int error));

static MRGetNowPlayingInfoFn mrGetNowPlayingInfo = NULL;
static MRQueueCreateFn mrQueueCreate = NULL;
static MRQueueDestroyFn mrQueueDestroy = NULL;
static MRQueueSetIntFn mrQueueSetIDType = NULL;
static MRQueueSetStrFn mrQueueSetStringID = NULL;
static MRQueueSetInt64Fn mrQueueSetIntPID = NULL;
static MRQueueSetBoolFn mrQueueSetImmediate = NULL;
static MRQueueSetIntFn mrQueueSetReplace = NULL;
static MRSetSystemQueueFn mrSetSystemQueue = NULL;

static void MRLoadMediaRemote(void) {
    static dispatch_once_t onceToken;
    dispatch_once(&onceToken, ^{
        void *handle = dlopen("/System/Library/PrivateFrameworks/MediaRemote.framework/MediaRemote", RTLD_LAZY);
        if (handle == NULL) return;
        mrGetNowPlayingInfo = (MRGetNowPlayingInfoFn)dlsym(handle, "MRMediaRemoteGetNowPlayingInfo");
        mrQueueCreate = (MRQueueCreateFn)dlsym(handle, "MRSystemAppPlaybackQueueCreate");
        mrQueueDestroy = (MRQueueDestroyFn)dlsym(handle, "MRSystemAppPlaybackQueueDestroy");
        mrQueueSetIDType = (MRQueueSetIntFn)dlsym(handle, "MRSystemAppPlaybackQueueSetRadioStationIDType");
        mrQueueSetStringID = (MRQueueSetStrFn)dlsym(handle, "MRSystemAppPlaybackQueueSetRadioStationStringIdentifier");
        mrQueueSetIntPID = (MRQueueSetInt64Fn)dlsym(handle, "MRSystemAppPlaybackQueueSetRadioStationIntegerPID");
        mrQueueSetImmediate = (MRQueueSetBoolFn)dlsym(handle, "MRSystemAppPlaybackQueueSetIsRequestingImmediatePlayback");
        mrQueueSetReplace = (MRQueueSetIntFn)dlsym(handle, "MRSystemAppPlaybackQueueSetReplaceIntent");
        mrSetSystemQueue = (MRSetSystemQueueFn)dlsym(handle, "MRMediaRemoteSetSystemAppPlaybackQueue");
    });
}

static NSDictionary *MRCopyNowPlayingInfo(void) {
    MRLoadMediaRemote();
    if (mrGetNowPlayingInfo == NULL) return nil;
    __block NSDictionary *result = nil;
    dispatch_semaphore_t sem = dispatch_semaphore_create(0);
    mrGetNowPlayingInfo(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^(CFDictionaryRef info) {
        if (info != NULL) {
            result = [(__bridge NSDictionary *)info copy];
        }
        dispatch_semaphore_signal(sem);
    });
    dispatch_semaphore_wait(sem, dispatch_time(DISPATCH_TIME_NOW, (int64_t)(1.5 * NSEC_PER_SEC)));
    return result;
}

static NSString *MRDictString(NSDictionary *dict, NSString *key) {
    if (![dict isKindOfClass:[NSDictionary class]]) return @"";
    id val = dict[key];
    return [val isKindOfClass:[NSString class]] ? val : @"";
}

static long long MRDictInt64(NSDictionary *dict, NSString *key) {
    if (![dict isKindOfClass:[NSDictionary class]]) return 0;
    id val = dict[key];
    return [val respondsToSelector:@selector(longLongValue)] ? [val longLongValue] : 0;
}

static BOOL MRStartRadioStation(NSString *stationID, long long numericID, BOOL shouldPlay, NSString **errorOut) {
    MRLoadMediaRemote();
    if (mrQueueCreate != NULL && mrQueueDestroy != NULL && mrQueueSetIDType != NULL &&
        mrQueueSetImmediate != NULL && mrQueueSetReplace != NULL && mrSetSystemQueue != NULL &&
        ((stationID.length > 0 && mrQueueSetStringID != NULL) ||
         (numericID != 0 && mrQueueSetIntPID != NULL))) {
        void *q = mrQueueCreate(NULL, 2); // 2 = RadioStation
        if (q != NULL) {
            if (stationID.length > 0) {
                mrQueueSetIDType(q, 2); // 2 = StationStringID
                mrQueueSetStringID(q, (__bridge CFStringRef)stationID);
            } else {
                mrQueueSetIDType(q, 1); // 1 = IntegerPID
                mrQueueSetIntPID(q, (int64_t)numericID);
            }
            mrQueueSetImmediate(q, shouldPlay ? true : false);
            mrQueueSetReplace(q, 1); // 1 = Replace

            dispatch_semaphore_t sem = dispatch_semaphore_create(0);
            __block int mrErr = -1;
            mrSetSystemQueue(q, dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^(int err) {
                mrErr = err;
                dispatch_semaphore_signal(sem);
            });
            long timedOut = dispatch_semaphore_wait(sem, dispatch_time(DISPATCH_TIME_NOW, (int64_t)(6.0 * NSEC_PER_SEC)));
            mrQueueDestroy(q);
            if (timedOut == 0 && mrErr == 0) {
                return YES;
            }
            if (errorOut != NULL) {
                *errorOut = timedOut != 0
                    ? @"radio handoff timed out"
                    : [NSString stringWithFormat:@"radio handoff failed (error %d)", mrErr];
            }
            NSLog(@"[MusicRemote] MRMediaRemoteSetSystemAppPlaybackQueue failed (timeout=%ld err=%d)", timedOut, mrErr);
        }
    }

    if (stationID.length > 0) {
        NSDictionary *paramsDict = @{@"id": stationID, @"kind": @"radioStation", @"isLibrary": @NO};
        MPMusicPlayerPlayParameters *playParams = [[MPMusicPlayerPlayParameters alloc] initWithDictionary:paramsDict];
        if (playParams != nil) {
            MPMusicPlayerPlayParametersQueueDescriptor *ppDesc =
                [[MPMusicPlayerPlayParametersQueueDescriptor alloc] initWithPlayParametersQueue:@[playParams]];
            MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
            [player setQueueWithDescriptor:ppDesc];
            [player prepareToPlayWithCompletionHandler:^(NSError *error) {
                if (error != nil) NSLog(@"[MusicRemote] radio playParams prepare failed: %@", error.localizedDescription);
            }];
            if (shouldPlay) [player play];
            else [player pause];
            return YES;
        }
    }
    return NO;
}

@interface MRBridge : NSObject
+ (instancetype)sharedBridge;
- (void)start;
- (dispatch_queue_t)workQueue;
@end

@interface MRBridge ()
@property (nonatomic) dispatch_queue_t workQueue;
- (void)installDarwinObserver;
- (void)writeMarker:(NSString *)name;
- (void)trace:(NSString *)format, ...;
- (void)applicationDidBecomeActive:(NSNotification *)notification;
- (void)processRequest;
- (void)sendResponse:(NSDictionary *)response;
- (NSDictionary *)dispatchAction:(NSString *)action args:(NSDictionary *)args;
- (NSDictionary *)queueAlbum:(NSDictionary *)args;
- (NSDictionary *)queueArtist:(NSDictionary *)args;
- (NSDictionary *)queueSong:(NSDictionary *)args;
- (NSDictionary *)queueByID:(NSDictionary *)args;
- (NSDictionary *)queueByStore:(NSDictionary *)args;
- (NSString *)showAlbumPageWithID:(NSString *)albumID country:(NSString *)country;
- (NSDictionary *)openAlbum:(NSDictionary *)args;
- (NSDictionary *)searchSongs:(NSDictionary *)args;
- (NSDictionary *)libraryStats;
- (NSDictionary *)volumeAction:(NSDictionary *)args;
- (NSDictionary *)love:(NSDictionary *)args;
- (NSDictionary *)snapshotAction;
- (NSDictionary *)handoffAction:(NSDictionary *)args;
- (NSDictionary *)seekAction:(NSDictionary *)args;
- (NSDictionary *)finishQueue:(NSArray<MPMediaItem *> *)songs mode:(NSString *)mode
                      matched:(NSString *)matched others:(NSArray<NSString *> *)others;
@end

static void MRRequestCallback(CFNotificationCenterRef center, void *observer, CFNotificationName name,
                              const void *object, CFDictionaryRef userInfo) {
    (void)center; (void)name; (void)object; (void)userInfo;
    MRBridge *bridge = (__bridge MRBridge *)observer;
    [bridge writeMarker:@"notified.txt"];
    // Claim synchronously on this callback thread: it runs promptly even while
    // the device is locked, whereas either dispatch queue can sit unrun for
    // tens of seconds then, long enough for the CLI to give up and delete the
    // request file. processRequest claims here and hops to the work queue only
    // for the player calls themselves.
    [bridge processRequest];
}

@implementation MRBridge

+ (instancetype)sharedBridge {
    static MRBridge *bridge = nil;
    static dispatch_once_t onceToken;
    dispatch_once(&onceToken, ^{
        bridge = [[MRBridge alloc] init];
        // All player calls run here, never on Music.app's main thread: calling
        // the system player from the main thread deadlocks against the app.
        bridge.workQueue = dispatch_queue_create("com.saihgupr.musicremote.work", DISPATCH_QUEUE_SERIAL);
        // A default-QoS queue can sit unrun for tens of seconds while the device
        // is locked (measured: request callbacks processed 23 s late, after the
        // CLI had already given up and deleted the request). User-initiated
        // priority keeps the bridge responsive under the lock screen.
        dispatch_set_target_queue(bridge.workQueue, dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0));
    });
    return bridge;
}

- (void)start {
    MREnsureDirectory();
    [self writeMarker:@"loaded.txt"];
    [self installDarwinObserver];
    [[NSNotificationCenter defaultCenter] addObserver:self
                                             selector:@selector(applicationDidBecomeActive:)
                                                 name:UIApplicationDidBecomeActiveNotification
                                               object:nil];
    NSLog(@"[MusicRemote] bridge started");
    // Touch the system player once so the first real command does not pay the
    // multi-second cold start of mediaserverd's now-playing handshake.
    dispatch_async([self workQueue], ^{
        MRRefreshTargetsFile();
        (void)[MPMusicPlayerController systemMusicPlayer].playbackState;
        NSLog(@"[MusicRemote] player warmed");
    });
    // The CLI posts before it launches us when Music.app was closed, so the
    // notification is already gone by now. Pick up any request left waiting.
    if ([[NSFileManager defaultManager] fileExistsAtPath:kMusicRemoteRequestPath]) {
        [self processRequest];
    }
}

// Diagnostic breadcrumb: proves the dylib loaded and a notification arrived.
- (void)writeMarker:(NSString *)name {
    NSString *text = [NSString stringWithFormat:@"%@ %.0f", name, [NSDate date].timeIntervalSince1970];
    NSString *path = [kMusicRemoteDirectory stringByAppendingPathComponent:name];
    [text writeToFile:path atomically:YES encoding:NSUTF8StringEncoding error:nil];
}

// Append-only breadcrumb trail for the request path. Appends instead of
// read-rewrite-all: the claim runs on the main queue and dispatch on the work
// queue, so whole-file rewrites raced and lost lines.
- (void)trace:(NSString *)format, ... {
    va_list arguments;
    va_start(arguments, format);
    NSString *line = [[NSString alloc] initWithFormat:format arguments:arguments];
    va_end(arguments);
    NSString *path = [kMusicRemoteDirectory stringByAppendingPathComponent:@"trace.log"];
    NSString *text = [NSString stringWithFormat:@"%.1f %@\n", [NSDate date].timeIntervalSince1970, line];
    NSFileManager *fm = [NSFileManager defaultManager];
    if (![fm fileExistsAtPath:path]) {
        [text writeToFile:path atomically:NO encoding:NSUTF8StringEncoding error:nil];
        return;
    }
    NSFileHandle *handle = [NSFileHandle fileHandleForUpdatingAtPath:path];
    if (handle) {
        [handle seekToEndOfFile];
        [handle writeData:[text dataUsingEncoding:NSUTF8StringEncoding]];
        [handle closeFile];
    }
}

// Remove first so a re-arm cannot register the callback twice.
- (void)installDarwinObserver {
    CFNotificationCenterRef center = CFNotificationCenterGetDarwinNotifyCenter();
    CFNotificationCenterRemoveEveryObserver(center, (__bridge const void *)self);
    CFNotificationCenterAddObserver(center, (__bridge const void *)self, MRRequestCallback,
                                    (__bridge CFStringRef)kMusicRemoteRequestNote, NULL,
                                    CFNotificationSuspensionBehaviorDeliverImmediately);
}

// Darwin notifications are dropped while suspended, so re-register on wake.
- (void)applicationDidBecomeActive:(NSNotification *)notification {
    (void)notification;
    MREnsureDirectory();
    [self installDarwinObserver];
    NSLog(@"[MusicRemote] re-armed after activation");
}

// Called synchronously from the Darwin callback (see MRRequestCallback):
// claim and unlink the request file promptly, then hand the player work
// to the work queue.
- (void)processRequest {
    NSData *requestData = [NSData dataWithContentsOfFile:kMusicRemoteRequestPath];
    [self trace:@"process reqData=%lu", (unsigned long)requestData.length];
    if (requestData == nil) return;
    // Unlink before acting, so a repeat notification cannot replay this command.
    unlink([kMusicRemoteRequestPath fileSystemRepresentation]);

    id parsed = [NSJSONSerialization JSONObjectWithData:requestData options:0 error:nil];
    if (![parsed isKindOfClass:[NSDictionary class]]) {
        NSLog(@"[MusicRemote] request is not a JSON object");
        [self sendResponse:@{@"id": @"", @"ok": @NO, @"error": @"request is not a JSON object"}];
        return;
    }

    NSDictionary *request = parsed;
    NSString *requestID = [request[@"id"] isKindOfClass:[NSString class]] ? request[@"id"] : @"";
    NSString *action = [request[@"action"] isKindOfClass:[NSString class]] ? request[@"action"] : @"";
    NSDictionary *args = [request[@"args"] isKindOfClass:[NSDictionary class]] ? request[@"args"] : @{};
    NSLog(@"[MusicRemote] request %@ action=%@", requestID, action);

    // The CLI leaves its request file behind when it times out (SpringBoard can
    // be busy for tens of seconds); honour a late claim, but never a stale one.
    NSNumber *ts = [request[@"ts"] isKindOfClass:[NSNumber class]] ? request[@"ts"] : nil;
    if (ts) {
        NSTimeInterval age = [[NSDate date] timeIntervalSince1970] - ts.doubleValue;
        if (age > 120) {
            [self trace:@"discard stale request age=%.0f action=%@", age, action];
            [self sendResponse:@{@"id": requestID, @"ok": @NO, @"error": @"request expired"}];
            return;
        }
    }

    dispatch_async([self workQueue], ^{
        NSDictionary *response = nil;
        @try {
            [self trace:@"dispatch %@", action];
            NSDictionary *data = [self dispatchAction:action args:args];
            [self trace:@"dispatch done %@", action];
            response = @{@"id": requestID, @"ok": @YES, @"data": data ?: @{}};
        } @catch (NSException *exception) {
            [self trace:@"exception %@", exception.reason];
            response = @{@"id": requestID, @"ok": @NO, @"error": exception.reason ?: @"unknown error"};
        }
        [self sendResponse:response];
    });
}

- (void)sendResponse:(NSDictionary *)response {
    NSError *error = nil;
    NSData *data = [NSJSONSerialization dataWithJSONObject:response options:0 error:&error];
    if (data == nil) {
        NSLog(@"[MusicRemote] cannot encode response: %@", error.localizedDescription);
        return;
    }
    MREnsureDirectory();
    NSString *temporaryPath = [kMusicRemoteResponsePath stringByAppendingString:@".tmp"];
    if (![data writeToFile:temporaryPath atomically:NO]) {
        [self trace:@"response write failed %@", temporaryPath];
        return;
    }
    if (rename([temporaryPath fileSystemRepresentation],
               [kMusicRemoteResponsePath fileSystemRepresentation]) != 0) {
        [self trace:@"response rename failed"];
        return;
    }
    [self trace:@"response written ok=%@", response[@"ok"]];

    CFNotificationCenterPostNotificationWithOptions(CFNotificationCenterGetDarwinNotifyCenter(),
                                                    (__bridge CFStringRef)kMusicRemoteResponseNote,
                                                    NULL, NULL, kCFNotificationDeliverImmediately);
    NSLog(@"[MusicRemote] response %@ ok=%@", response[@"id"], response[@"ok"]);
}

- (NSDictionary *)dispatchAction:(NSString *)action args:(NSDictionary *)args {
    MRRefreshTargetsFile();
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    if ([action isEqualToString:@"status"]) return MRStatusDict();
    if ([action isEqualToString:@"snapshot"]) return [self snapshotAction];
    if ([action isEqualToString:@"handoff"]) return [self handoffAction:args];
    if ([action isEqualToString:@"seek"]) return [self seekAction:args];
    if ([action isEqualToString:@"play"]) { [player play]; return MRStatusDict(); }
    if ([action isEqualToString:@"pause"]) { [player pause]; return MRStatusDict(); }
    if ([action isEqualToString:@"next"]) { [player skipToNextItem]; return MRStatusDict(); }
    if ([action isEqualToString:@"prev"]) { [player skipToPreviousItem]; return MRStatusDict(); }
    if ([action isEqualToString:@"toggle"]) {
        if (player.playbackState == MPMusicPlaybackStatePlaying) [player pause]; else [player play];
        return MRStatusDict();
    }
    if ([action isEqualToString:@"queueAlbum"]) return [self queueAlbum:args];
    if ([action isEqualToString:@"queueArtist"]) return [self queueArtist:args];
    if ([action isEqualToString:@"queueSong"]) return [self queueSong:args];
    if ([action isEqualToString:@"queueByID"]) return [self queueByID:args];
    if ([action isEqualToString:@"queueByStore"]) return [self queueByStore:args];
    if ([action isEqualToString:@"openAlbum"]) return [self openAlbum:args];
    if ([action isEqualToString:@"search"]) return [self searchSongs:args];
    if ([action isEqualToString:@"library"]) return [self libraryStats];
    if ([action isEqualToString:@"volume"]) return [self volumeAction:args];
    if ([action isEqualToString:@"love"]) return [self love:args];

    MRFail(@"unknown action \"%@\"", action);
    return @{};
}

- (NSDictionary *)snapshotAction {
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    MPMediaItem *item = player.nowPlayingItem;

    NSDictionary *mrInfo = MRCopyNowPlayingInfo();
    id isMusicVal = mrInfo[@"kMRMediaRemoteNowPlayingInfoIsMusicApp"];
    BOOL mrBelongsToMusic = (isMusicVal != nil) ? [isMusicVal boolValue] : (item != nil);
    if (!mrBelongsToMusic) mrInfo = nil;

    NSDictionary *colInfo = [mrInfo[@"kMRMediaRemoteNowPlayingInfoCollectionInfo"] isKindOfClass:[NSDictionary class]]
        ? mrInfo[@"kMRMediaRemoteNowPlayingInfoCollectionInfo"] : nil;
    NSDictionary *colIDs = [colInfo[@"kMRMediaRemoteNowPlayingCollectionInfoKeyIdentifiers"] isKindOfClass:[NSDictionary class]]
        ? colInfo[@"kMRMediaRemoteNowPlayingCollectionInfoKeyIdentifiers"] : nil;

    NSString *stationID = MRDictString(mrInfo, @"kMRMediaRemoteNowPlayingInfoRadioStationStringIdentifier");
    if (stationID.length == 0) stationID = MRDictString(colIDs, @"kMRMediaRemoteNowPlayingInfoRadioStationStringIdentifier");
    NSString *stationHash = MRDictString(mrInfo, @"kMRMediaRemoteNowPlayingInfoRadioStationHash");
    if (stationHash.length == 0) stationHash = MRDictString(colIDs, @"kMRMediaRemoteNowPlayingInfoRadioStationHash");
    NSString *stationName = MRDictString(mrInfo, @"kMRMediaRemoteNowPlayingInfoRadioStationName");
    if (stationName.length == 0) stationName = MRDictString(colInfo, @"kMRMediaRemoteNowPlayingCollectionInfoKeyTitle");
    long long stationNumericID = MRDictInt64(mrInfo, @"kMRMediaRemoteNowPlayingInfoRadioStationIdentifier");
    if (stationNumericID == 0) stationNumericID = MRDictInt64(colIDs, @"kMRMediaRemoteNowPlayingInfoRadioStationIdentifier");
    NSString *colType = MRDictString(colInfo, @"kMRMediaRemoteNowPlayingCollectionInfoKeyCollectionType");

    BOOL isRadio = (stationID.length > 0 || stationHash.length > 0 || stationNumericID != 0 ||
                    [colType isEqualToString:@"kMRMediaRemoteNowPlayingCollectionInfoCollectionTypeRadio"]);
    BOOL isLive = [mrInfo[@"kMRMediaRemoteNowPlayingInfoIsAlwaysLive"] boolValue];

    if (item == nil && !isRadio) MRFail(@"nothing is playing");

    NSMutableDictionary *data = [MRStatusDict() mutableCopy];
    if (item == nil && mrInfo != nil) {
        NSString *t = MRDictString(mrInfo, @"kMRMediaRemoteNowPlayingInfoTitle");
        NSString *a = MRDictString(mrInfo, @"kMRMediaRemoteNowPlayingInfoArtist");
        NSString *al = MRDictString(mrInfo, @"kMRMediaRemoteNowPlayingInfoAlbum");
        if (t.length > 0) data[@"title"] = t;
        if (a.length > 0) data[@"artist"] = a;
        if (al.length > 0) data[@"album"] = al;
        if ([data[@"state"] isEqualToString:@"stopped"]) {
            double rate = [mrInfo[@"kMRMediaRemoteNowPlayingInfoPlaybackRate"] respondsToSelector:@selector(doubleValue)]
                ? [mrInfo[@"kMRMediaRemoteNowPlayingInfoPlaybackRate"] doubleValue] : 0.0;
            if (rate > 0.0) data[@"state"] = @"playing";
        }
    }
    if ([data[@"storeID"] length] == 0 && mrInfo != nil) {
        long long mrStore = MRDictInt64(mrInfo, @"kMRMediaRemoteNowPlayingInfoiTunesStoreIdentifier");
        if (mrStore > 0) data[@"storeID"] = [NSString stringWithFormat:@"%lld", mrStore];
    }

    if (isRadio) {
        data[@"isRadio"] = @YES;
        data[@"isLive"] = @(isLive);
        if (stationID.length > 0) data[@"stationID"] = stationID;
        if (stationHash.length > 0) data[@"stationHash"] = stationHash;
        if (stationName.length > 0) data[@"stationName"] = stationName;
        if (stationNumericID != 0) data[@"stationNumericID"] = [NSString stringWithFormat:@"%lld", stationNumericID];
    }

    NSUInteger index = player.indexOfNowPlayingItem;
    NSUInteger total = [player respondsToSelector:@selector(numberOfItems)] ? player.numberOfItems : 0;
    const NSUInteger maxItems = 600;

    NSUInteger start = 0;
    NSUInteger count = MIN(total, maxItems);
    if (total > maxItems && index != NSNotFound && index < total) {
        NSUInteger keepBefore = 50;
        start = index > keepBefore ? index - keepBefore : 0;
        if (start + maxItems > total) start = total - maxItems;
        count = maxItems;
    }

    NSMutableArray<NSDictionary *> *queue = [NSMutableArray arrayWithCapacity:count ?: 1];
    NSInteger queueIndex = -1;
    BOOL canEnumerate = [player respondsToSelector:@selector(nowPlayingItemAtIndex:)];
    if (canEnumerate && count > 0) {
        for (NSUInteger offset = 0; offset < count; offset++) {
            NSUInteger i = start + offset;
            MPMediaItem *qItem = [player nowPlayingItemAtIndex:i];
            if (qItem == nil) {
                if (i == index) qItem = item;
                else continue;
            }
            NSString *storeID = MRItemString(qItem, MPMediaItemPropertyPlaybackStoreID);
            if (storeID.length == 0 && i == index) {
                storeID = MRItemString(item, MPMediaItemPropertyPlaybackStoreID);
            }
            NSMutableDictionary *entry = [NSMutableDictionary dictionary];
            if (storeID.length > 0 && strtoull(storeID.UTF8String, NULL, 10) > 0) {
                entry[@"storeID"] = storeID;
            } else {
                NSString *t = MRItemString(qItem, MPMediaItemPropertyTitle);
                NSString *a = MRItemString(qItem, MPMediaItemPropertyArtist);
                NSString *al = MRItemString(qItem, MPMediaItemPropertyAlbumTitle);
                if (t.length > 0) entry[@"title"] = t;
                if (a.length > 0) entry[@"artist"] = a;
                if (al.length > 0) entry[@"album"] = al;
            }
            if (entry.count == 0) continue;
            if (i == index) queueIndex = (NSInteger)queue.count;
            [queue addObject:entry];
        }
    }

    if (queue.count == 0 && item != nil) {
        NSMutableDictionary *entry = [NSMutableDictionary dictionary];
        NSString *storeID = MRItemString(item, MPMediaItemPropertyPlaybackStoreID);
        if (storeID.length > 0 && strtoull(storeID.UTF8String, NULL, 10) > 0) {
            entry[@"storeID"] = storeID;
        } else {
            NSString *t = MRItemString(item, MPMediaItemPropertyTitle);
            NSString *a = MRItemString(item, MPMediaItemPropertyArtist);
            NSString *al = MRItemString(item, MPMediaItemPropertyAlbumTitle);
            if (t.length > 0) entry[@"title"] = t;
            if (a.length > 0) entry[@"artist"] = a;
            if (al.length > 0) entry[@"album"] = al;
        }
        if (entry.count > 0) {
            [queue addObject:entry];
            queueIndex = 0;
        }
    }

    data[@"queue"] = queue;
    data[@"queueIndex"] = @(queueIndex);
    return data;
}

- (NSDictionary *)handoffAction:(NSDictionary *)args {
    NSString *stationID = MRStringArgument(args, @"stationID");
    NSString *stationNumericStr = MRStringArgument(args, @"stationNumericID");
    NSString *stationName = MRStringArgument(args, @"stationName");
    long long stationNumericID = stationNumericStr.length > 0 ? strtoll(stationNumericStr.UTF8String, NULL, 10) : 0;
    NSArray *rawStoreIDs = [args[@"ids"] isKindOfClass:[NSArray class]] ? args[@"ids"] : nil;
    NSArray *rawPIDs = [args[@"pids"] isKindOfClass:[NSArray class]] ? args[@"pids"] : nil;
    NSString *start = MRStringArgument(args, @"start");
    double elapsed = [args[@"elapsed"] respondsToSelector:@selector(doubleValue)] ? MAX(0.0, [args[@"elapsed"] doubleValue]) : 0.0;
    BOOL shouldPlay = [args[@"play"] respondsToSelector:@selector(boolValue)] ? [args[@"play"] boolValue] : YES;
    NSString *shuffleStr = MRStringArgument(args, @"shuffle") ?: @"off";
    NSString *repeatStr = MRStringArgument(args, @"repeat") ?: @"none";

    if (stationID.length > 0 || stationNumericID != 0) {
        NSString *radioError = nil;
        if (!MRStartRadioStation(stationID, stationNumericID, shouldPlay, &radioError)) {
            NSString *label = stationName.length > 0 ? stationName : (stationID.length > 0 ? stationID : @"radio station");
            MRFail(@"%@", radioError ?: [NSString stringWithFormat:@"could not start %@", label]);
        }
        MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
        if (shouldPlay) {
            // Give Music.app a moment to load the live stream metadata so status reflects it.
            for (int i = 0; i < 8; i++) {
                if (player.playbackState == MPMusicPlaybackStatePlaying && player.nowPlayingItem != nil) break;
                usleep(150000);
            }
        }
        NSMutableDictionary *data = [MRStatusDict() mutableCopy];
        data[@"queued"] = @1;
        data[@"played"] = @(shouldPlay);
        data[@"isRadio"] = @YES;
        if (stationID.length > 0) data[@"stationID"] = stationID;
        if (stationName.length > 0) data[@"stationName"] = stationName;
        return data;
    }

    MPMusicPlayerQueueDescriptor *descriptor = nil;
    NSUInteger queuedCount = 0;

    if (rawStoreIDs.count > 0) {
        NSMutableArray<NSString *> *ids = [NSMutableArray arrayWithCapacity:rawStoreIDs.count];
        for (id value in rawStoreIDs) {
            NSString *text = [value isKindOfClass:[NSString class]] ? value : [value description];
            if (strtoull(text.UTF8String, NULL, 10) > 0) [ids addObject:text];
        }
        if (ids.count == 0) MRFail(@"no usable store ids for handoff");

        MPMusicPlayerStoreQueueDescriptor *storeDesc =
            [[MPMusicPlayerStoreQueueDescriptor alloc] initWithStoreIDs:ids];
        NSString *effectiveStart = (start.length > 0 && [ids containsObject:start]) ? start : ids.firstObject;
        storeDesc.startItemID = effectiveStart;
        if (elapsed > 0.5 && effectiveStart.length > 0) {
            [storeDesc setStartTime:elapsed forItemWithStoreID:effectiveStart];
        }
        descriptor = storeDesc;
        queuedCount = ids.count;
    } else if (rawPIDs.count > 0) {
        NSMutableArray<MPMediaItem *> *items = [NSMutableArray arrayWithCapacity:rawPIDs.count];
        MPMediaItem *startItem = nil;
        unsigned long long startPID = start.length > 0 ? strtoull(start.UTF8String, NULL, 10) : 0;
        for (id value in rawPIDs) {
            NSString *text = [value isKindOfClass:[NSString class]] ? value : [value description];
            unsigned long long pid = strtoull(text.UTF8String, NULL, 10);
            if (pid == 0) continue;
            MPMediaQuery *q = [MPMediaQuery songsQuery];
            [q addFilterPredicate:[MPMediaPropertyPredicate predicateWithValue:@(pid) forProperty:MPMediaItemPropertyPersistentID]];
            MPMediaItem *found = q.items.firstObject;
            if (found != nil) {
                [items addObject:found];
                if (startPID != 0 && pid == startPID && startItem == nil) startItem = found;
            }
        }
        if (items.count == 0) MRFail(@"no matching local songs found for handoff");
        MPMediaItemCollection *collection = [MPMediaItemCollection collectionWithItems:items];
        MPMusicPlayerMediaItemQueueDescriptor *itemDesc =
            [[MPMusicPlayerMediaItemQueueDescriptor alloc] initWithItemCollection:collection];
        if (startItem == nil) startItem = items.firstObject;
        itemDesc.startItem = startItem;
        if (elapsed > 0.5 && startItem != nil) {
            [itemDesc setStartTime:elapsed forItem:startItem];
        }
        descriptor = itemDesc;
        queuedCount = items.count;
    } else {
        MRFail(@"handoff needs \"ids\", \"pids\", or \"stationID\"");
    }

    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    MPMusicShuffleMode targetShuffle = MRShuffleModeFromString(shuffleStr);
    MPMusicRepeatMode targetRepeat = MRRepeatModeFromString(repeatStr);

    if (targetShuffle != MPMusicShuffleModeDefault) player.shuffleMode = targetShuffle;
    if (targetRepeat != MPMusicRepeatModeDefault) player.repeatMode = targetRepeat;

    [player setQueueWithDescriptor:descriptor];

    __block NSError *prepareError = nil;
    dispatch_semaphore_t ready = dispatch_semaphore_create(0);
    [player prepareToPlayWithCompletionHandler:^(NSError *error) {
        prepareError = error;
        dispatch_semaphore_signal(ready);
    }];

    if (shouldPlay) {
        // Call play immediately like queueByStore so cold-started Music.app activates instead of stalling.
        [player play];
        dispatch_semaphore_wait(ready, dispatch_time(DISPATCH_TIME_NOW, (int64_t)(2.0 * NSEC_PER_SEC)));
    } else {
        dispatch_semaphore_wait(ready, dispatch_time(DISPATCH_TIME_NOW, (int64_t)(2.5 * NSEC_PER_SEC)));
    }
    if (prepareError != nil) {
        NSLog(@"[MusicRemote] handoff prepare failed: %@", prepareError.localizedDescription);
    }

    // Re-apply shuffle and repeat after prepare: setQueueWithDescriptor can restore Music's prior modes.
    if (targetShuffle != MPMusicShuffleModeDefault) player.shuffleMode = targetShuffle;
    if (targetRepeat != MPMusicRepeatModeDefault) player.repeatMode = targetRepeat;

    if (shouldPlay) {
        if (elapsed > 0.5 && fabs(player.currentPlaybackTime - elapsed) > 2.0) {
            player.currentPlaybackTime = elapsed;
        }
    } else {
        if (elapsed > 0.5) player.currentPlaybackTime = elapsed;
        [player pause];
    }

    NSMutableDictionary *data = [MRStatusDict() mutableCopy];
    NSUInteger total = [data[@"total"] unsignedIntegerValue];
    if (prepareError != nil && total == 0 && player.nowPlayingItem == nil) {
        MRFail(@"handoff failed: %@", prepareError.localizedDescription);
    }
    data[@"queued"] = @(queuedCount);
    data[@"played"] = @(shouldPlay);
    return data;
}

- (NSDictionary *)love:(NSDictionary *)args {
    MPMediaItem *item = [MPMusicPlayerController systemMusicPlayer].nowPlayingItem;
    if (item == nil) MRFail(@"nothing is playing");
    NSNumber *pid = [item valueForProperty:MPMediaItemPropertyPersistentID];
    if (![pid isKindOfClass:[NSNumber class]]) MRFail(@"no track id for the playing song");
    BOOL on = YES;
    if ([args[@"on"] isKindOfClass:[NSNumber class]]) on = [args[@"on"] boolValue];
    MPMediaLibrary *library = [MPMediaLibrary defaultMediaLibrary];
    if (![library respondsToSelector:@selector(setValues:forProperties:forItemPersistentIDs:)]) {
        MRFail(@"this iOS version cannot set the loved state");
    }
    // 2 is loved, 0 is clear. Writing the database directly would race
    // medialibraryd, so go through the library object that owns the write.
    // The "changed" pair marks the row for the next iCloud library sync;
    // without it the love stays local and can be overwritten by the cloud.
    // Dates in this database count seconds from 2001, as integers.
    // iOS 15 takes the date as that integer. iOS 17 wants an NSDate and throws
    // on a number before writing anything, so retry with one.
    NSArray *properties = @[@"likedState", @"likedStateChanged", @"likedStateChangedDate"];
    NSDate *now = [NSDate date];
    long long appleNow = (long long)now.timeIntervalSince1970 - 978307200LL;
    @try {
        [library setValues:@[on ? @2 : @0, @1, @(appleNow)]
              forProperties:properties forItemPersistentIDs:@[pid]];
    } @catch (NSException *exception) {
        NSLog(@"[MusicRemote] love: integer date refused (%@), retrying with NSDate", exception.reason);
        [library setValues:@[on ? @2 : @0, @1, now]
              forProperties:properties forItemPersistentIDs:@[pid]];
    }
    NSMutableDictionary *data = [MRStatusDict() mutableCopy];
    data[@"loved"] = @(on);
    data[@"trackID"] = MRIDString(item, MPMediaItemPropertyPersistentID);
    return data;
}

- (NSDictionary *)queueAlbum:(NSDictionary *)args {
    NSString *query = MRQueryArgument(args);
    // albumsQuery comes back empty outside Music.app, so group songs by album
    // persistent ID and build the collections ourselves.
    NSMutableDictionary<NSNumber *, NSMutableArray<MPMediaItem *> *> *byAlbum = [NSMutableDictionary dictionary];
    for (MPMediaItem *song in [MPMediaQuery songsQuery].items ?: @[]) {
        id rawKey = [song valueForProperty:MPMediaItemPropertyAlbumPersistentID];
        NSNumber *key = [rawKey isKindOfClass:[NSNumber class]]
            ? rawKey
            : @([MRItemString(song, MPMediaItemPropertyAlbumTitle) hash]);
        NSMutableArray<MPMediaItem *> *bucket = byAlbum[key];
        if (bucket == nil) {
            bucket = [NSMutableArray array];
            byAlbum[key] = bucket;
        }
        [bucket addObject:song];
    }

    MPMediaItemCollection *exact = nil;
    NSMutableArray<MPMediaItemCollection *> *partial = [NSMutableArray array];
    NSMutableArray<NSString *> *seenTitles = [NSMutableArray array];

    for (NSArray<MPMediaItem *> *bucket in byAlbum.allValues) {
        NSString *title = MRItemString(bucket.firstObject, MPMediaItemPropertyAlbumTitle);
        if (title.length == 0) continue;
        [seenTitles addObject:title];
        MPMediaItemCollection *album = [MPMediaItemCollection collectionWithItems:MRSortedSongs(bucket)];
        if (MRIsExact(title, query)) {
            if (exact == nil) exact = album;
        } else if (MRContains(title, query)) {
            [partial addObject:album];
        }
    }

    MPMediaItemCollection *chosen = exact;
    NSMutableArray<NSString *> *others = [NSMutableArray array];
    if (chosen == nil && partial.count > 0) {
        // Pick the largest album, and report the other candidates.
        chosen = partial.firstObject;
        for (MPMediaItemCollection *album in partial) {
            if (album.count > chosen.count) chosen = album;
        }
        for (MPMediaItemCollection *album in partial) {
            if (album != chosen && others.count < 5) [others addObject:MRAlbumTitleForCollection(album)];
        }
    }
    if (chosen == nil) {
        NSMutableArray<NSString *> *quoted = [NSMutableArray array];
        for (NSString *title in MRNearbyAlbumTitles(seenTitles)) {
            [quoted addObject:[NSString stringWithFormat:@"\"%@\"", title]];
        }
        NSString *suffix = quoted.count > 0 ? [NSString stringWithFormat:@" (saw: %@)", [quoted componentsJoinedByString:@", "]] : @"";
        MRFail(@"no album matched \"%@\"%@", query, suffix);
    }

    NSString *matched = MRAlbumTitleForCollection(chosen);
    return [self finishQueue:MRSortedSongs(chosen.items) mode:MRModeArgument(args)
                     matched:matched others:others];
}

- (NSDictionary *)queueArtist:(NSDictionary *)args {
    NSString *query = MRQueryArgument(args);
    NSMutableArray<MPMediaItem *> *exact = [NSMutableArray array];
    NSMutableArray<MPMediaItem *> *partial = [NSMutableArray array];
    for (MPMediaItem *song in [MPMediaQuery songsQuery].items ?: @[]) {
        NSString *artist = MRItemString(song, MPMediaItemPropertyArtist);
        if (MRIsExact(artist, query)) [exact addObject:song];
        else if (MRContains(artist, query)) [partial addObject:song];
    }

    NSArray<MPMediaItem *> *chosen = exact.count > 0 ? exact : partial;
    if (chosen.count == 0) MRFail(@"no artist matched \"%@\"", query);
    NSArray<MPMediaItem *> *songs = MRSortedSongs(chosen);
    return [self finishQueue:songs mode:MRModeArgument(args)
                     matched:MRItemString(songs.firstObject, MPMediaItemPropertyArtist) others:@[]];
}

- (NSDictionary *)queueSong:(NSDictionary *)args {
    NSString *query = MRQueryArgument(args);
    NSString *artistFilter = MRStringArgument(args, @"artist");
    MPMediaItem *exact = nil;
    MPMediaItem *firstPartial = nil;

    for (MPMediaItem *song in [MPMediaQuery songsQuery].items ?: @[]) {
        if (artistFilter.length > 0 && !MRContains(MRItemString(song, MPMediaItemPropertyArtist), artistFilter)) {
            continue;
        }
        NSString *title = MRItemString(song, MPMediaItemPropertyTitle);
        if (MRIsExact(title, query)) {
            exact = song;
            break;
        }
        if (firstPartial == nil && MRContains(title, query)) firstPartial = song;
    }

    MPMediaItem *chosen = exact ?: firstPartial;
    if (chosen == nil) MRFail(@"no song matched \"%@\"", query);
    return [self finishQueue:@[chosen] mode:MRModeArgument(args) matched:MRItemString(chosen, MPMediaItemPropertyTitle) others:@[]];
}

// Library counts, for sanity checks after an OS or library change.
- (NSDictionary *)libraryStats {
    NSArray<MPMediaItem *> *songs = [MPMediaQuery songsQuery].items ?: @[];
    NSMutableSet<NSNumber *> *albums = [NSMutableSet set];
    NSMutableSet<NSString *> *artists = [NSMutableSet set];
    for (MPMediaItem *song in songs) {
        id albumID = [song valueForProperty:MPMediaItemPropertyAlbumPersistentID];
        if ([albumID isKindOfClass:[NSNumber class]]) [albums addObject:albumID];
        NSString *artist = MRItemString(song, MPMediaItemPropertyArtist);
        if (artist.length > 0) [artists addObject:MRNormalize(artist)];
    }
    MPMediaLibraryAuthorizationStatus auth = [MPMediaLibrary authorizationStatus];
    return @{@"songs": @(songs.count), @"albums": @(albums.count),
             @"artists": @(artists.count), @"auth": @(auth)};
}

- (NSDictionary *)searchSongs:(NSDictionary *)args {
    NSString *query = MRQueryArgument(args);
    NSInteger limit = 10;
    id rawLimit = args[@"limit"];
    if ([rawLimit respondsToSelector:@selector(integerValue)] && [rawLimit integerValue] > 0) {
        limit = MIN((NSInteger)[rawLimit integerValue], 50);
    }

    NSMutableArray<NSDictionary *> *items = [NSMutableArray array];
    for (MPMediaItem *song in [MPMediaQuery songsQuery].items ?: @[]) {
        NSString *title = MRItemString(song, MPMediaItemPropertyTitle);
        if (!MRContains(title, query)) continue;
        [items addObject:@{
            @"title": title,
            @"artist": MRItemString(song, MPMediaItemPropertyArtist),
            @"album": MRItemString(song, MPMediaItemPropertyAlbumTitle),
            @"duration": @(song.playbackDuration)
        }];
        if ((NSInteger)items.count >= limit) break;
    }
    return @{@"count": @(items.count), @"items": items};
}

// Jump the playing item to a position. The handoff uses this to line the
// receiving device up with the sending one instead of leaving it behind.
- (NSDictionary *)seekAction:(NSDictionary *)args {
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    MPMediaItem *item = player.nowPlayingItem;
    if (item == nil) MRFail(@"nothing is playing");
    id rawPosition = args[@"position"];
    if (![rawPosition respondsToSelector:@selector(doubleValue)]) {
        MRFail(@"seek needs a numeric \"position\"");
    }
    double position = [rawPosition doubleValue];
    if (!isfinite(position) || position < 0.0) MRFail(@"seek needs a non-negative position");
    double duration = item.playbackDuration;
    if (duration > 0.0 && position > duration) position = MAX(0.0, duration - 0.25);
    player.currentPlaybackTime = position;
    // Let the player apply it so the status in the response, and the caller's
    // next sample, see the new position.
    for (int i = 0; i < 10; i++) {
        if (fabs(player.currentPlaybackTime - position) < 0.5) break;
        usleep(30000);
    }
    NSMutableDictionary *data = [MRStatusDict() mutableCopy];
    data[@"seeked"] = @(position);
    return data;
}

- (NSDictionary *)volumeAction:(NSDictionary *)args {
    id rawValue = args[@"value"];
    if (![rawValue respondsToSelector:@selector(floatValue)]) {
        MRFail(@"volume needs a numeric \"value\"");
    }
    float value = MAX(0.0f, MIN(1.0f, [rawValue floatValue]));
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
    [[MPMusicPlayerController systemMusicPlayer] setVolume:value];
#pragma clang diagnostic pop
    return @{@"volume": @(value)};
}

// Queue by Apple Music catalog (store) IDs, in order. This is the path that
// works for cloud items the process cannot enumerate, and it needs no library
// access at all. IDs arrive as strings because they are 64-bit.
- (NSDictionary *)queueByStore:(NSDictionary *)args {
    NSArray *rawIDs = args[@"ids"];
    if (![rawIDs isKindOfClass:[NSArray class]] || rawIDs.count == 0) {
        MRFail(@"queueByStore needs a non-empty \"ids\" array");
    }
    NSMutableArray<NSString *> *ids = [NSMutableArray arrayWithCapacity:rawIDs.count];
    for (id value in rawIDs) {
        NSString *text = [value isKindOfClass:[NSString class]] ? value : [value description];
        if (strtoull(text.UTF8String, NULL, 10) > 0) [ids addObject:text];
    }
    if (ids.count == 0) MRFail(@"no usable store ids");

    MPMusicPlayerStoreQueueDescriptor *descriptor =
        [[MPMusicPlayerStoreQueueDescriptor alloc] initWithStoreIDs:ids];
    NSString *start = MRStringArgument(args, @"start");
    if (start.length > 0) descriptor.startItemID = start;

    NSString *mode = MRModeArgument(args);
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    [self trace:@"queueByStore player ready mode=%@ ids=%lu", mode, (unsigned long)ids.count];
    // Queueing is always in album order, whatever shuffle was before.
    player.shuffleMode = MPMusicShuffleModeOff;
    if ([mode isEqualToString:@"replace"]) {
        [player setQueueWithDescriptor:descriptor];
        [self trace:@"queueByStore setQueue done"];
        [player prepareToPlayWithCompletionHandler:^(NSError *error) {
            if (error != nil) NSLog(@"[MusicRemote] prepare failed: %@", error.localizedDescription);
        }];
        // play can block for tens of seconds on a cold or backgrounded Music.app
        // (measured 25 s), which would blow the caller's timeout long before the
        // response. Issue it off-queue and answer with what we know.
        dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
            [player play];
        });
        [self trace:@"queueByStore play dispatched"];
    } else if ([mode isEqualToString:@"append"]) {
        [player appendQueueDescriptor:descriptor];
    } else if ([mode isEqualToString:@"next"]) {
        // Documented as "inserts after the now playing item": plays next.
        [player prependQueueDescriptor:descriptor];
    } else {
        MRFail(@"unknown mode \"%@\"", mode);
    }
    // Set again after the queue change: setting the queue re-applies the app's
    // own shuffle state, so the earlier assignment is not enough on its own.
    player.shuffleMode = MPMusicShuffleModeOff;

    // An album queue carries its album ID so its page can be shown right away.
    // Doing it in this same request keeps the page tied to the queue that
    // succeeded: there is no second round trip to time out or get lost.
    NSString *albumID = MRStringArgument(args, @"albumID");
    if (albumID.length > 0) {
        [self showAlbumPageWithID:albumID country:MRStringArgument(args, @"country")];
    }

    // No MRStatusDict here: on a cold/backgrounded player its property reads can
    // block for tens of seconds. The queue result is what the caller needs.
    return @{@"mode": mode, @"queued": @(ids.count)};
}

// Show an album's page in Music. A music.apple.com link only navigates the
// app: it does not touch the queue or start playback, so a queued album can
// be opened before its first track plays while the current song keeps going.
- (NSString *)showAlbumPageWithID:(NSString *)albumID country:(NSString *)country {
    if (albumID.length == 0 || strtoull(albumID.UTF8String, NULL, 10) == 0) return nil;
    NSCharacterSet *notLetters = [[NSCharacterSet letterCharacterSet] invertedSet];
    if (country.length != 2 || [country rangeOfCharacterFromSet:notLetters].location != NSNotFound) {
        country = [NSLocale currentLocale].countryCode ?: @"us";
    }
    NSString *text = [NSString stringWithFormat:@"https://music.apple.com/%@/album/%@",
                      country.lowercaseString, albumID];
    NSURL *url = [NSURL URLWithString:text];
    if (url == nil) return nil;
    [self trace:@"openAlbum %@", text];
    // UIKit calls belong on the main thread, and the request arrived on the
    // work queue. Hand the open over and answer right away: nothing waits on
    // the page showing.
    dispatch_async(dispatch_get_main_queue(), ^{
        UIApplication *application = [UIApplication sharedApplication];
        if ([application respondsToSelector:@selector(openURL:options:completionHandler:)]) {
            [application openURL:url options:@{} completionHandler:^(BOOL success) {
                if (!success) [self trace:@"openAlbum not handled %@", text];
            }];
        } else {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
            [application openURL:url];
#pragma clang diagnostic pop
        }
    });
    return text;
}

- (NSDictionary *)openAlbum:(NSDictionary *)args {
    NSString *albumID = MRStringArgument(args, @"id");
    if (albumID.length == 0 || strtoull(albumID.UTF8String, NULL, 10) == 0) {
        MRFail(@"openAlbum needs an album \"id\"");
    }
    NSString *text = [self showAlbumPageWithID:albumID country:MRStringArgument(args, @"country")];
    if (text == nil) MRFail(@"openAlbum could not build a url for album %@", albumID);
    return @{@"opened": @YES, @"url": text};
}

// Queue by persistent ID. The player resolves the track list itself, so this
// sees the whole library even though this process cannot enumerate all of it.
- (NSDictionary *)queueByID:(NSDictionary *)args {
    NSString *property = MRStringArgument(args, @"property") ?: @"album";
    NSString *rawID = MRStringArgument(args, @"id");
    if (rawID.length == 0) MRFail(@"queueByID needs an \"id\" string");
    unsigned long long pid = strtoull(rawID.UTF8String, NULL, 10);

    NSString *key = MPMediaItemPropertyAlbumPersistentID;
    if ([property isEqualToString:@"artist"]) key = MPMediaItemPropertyArtistPersistentID;
    else if ([property isEqualToString:@"song"]) key = MPMediaItemPropertyPersistentID;
    else if (![property isEqualToString:@"album"]) MRFail(@"unknown property \"%@\"", property);

    MPMediaQuery *query = [MPMediaQuery songsQuery];
    [query addFilterPredicate:[MPMediaPropertyPredicate predicateWithValue:@(pid) forProperty:key]];
    NSString *mode = MRModeArgument(args);
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    player.shuffleMode = MPMusicShuffleModeOff;

    if ([mode isEqualToString:@"replace"]) {
        MPMusicPlayerMediaItemQueueDescriptor *descriptor =
            [[MPMusicPlayerMediaItemQueueDescriptor alloc] initWithQuery:query];
        [player setQueueWithDescriptor:descriptor];
        [player prepareToPlayWithCompletionHandler:^(NSError *error) {
            if (error != nil) NSLog(@"[MusicRemote] prepare failed: %@", error.localizedDescription);
        }];
        // See queueByStore: play can block long on a cold player; issue it off-queue.
        dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
            [player play];
        });
    } else if ([mode isEqualToString:@"append"]) {
        MPMusicPlayerMediaItemQueueDescriptor *descriptor =
            [[MPMusicPlayerMediaItemQueueDescriptor alloc] initWithQuery:query];
        [player appendQueueDescriptor:descriptor];
    } else {
        MRFail(@"unknown mode \"%@\"", mode);
    }

    // Light response, no MRStatusDict (see queueByStore).
    return @{@"mode": mode, @"property": property, @"id": rawID, @"visible": @([query items].count)};
}

// Shared tail of every queue action. It queues, then reports the live state
// so the device test can see whether Music.app actually started playing.
- (NSDictionary *)finishQueue:(NSArray<MPMediaItem *> *)songs mode:(NSString *)mode
                      matched:(NSString *)matched others:(NSArray<NSString *> *)others {
    if (songs.count == 0) MRFail(@"nothing to queue");
    MPMediaItemCollection *collection = [MPMediaItemCollection collectionWithItems:songs];
    MPMusicPlayerController *player = [MPMusicPlayerController systemMusicPlayer];
    player.shuffleMode = MPMusicShuffleModeOff;

    if ([mode isEqualToString:@"replace"]) {
        [player setQueueWithItemCollection:collection];
        [player prepareToPlayWithCompletionHandler:^(NSError *error) {
            if (error != nil) {
                NSLog(@"[MusicRemote] prepare failed: %@", error.localizedDescription);
            }
        }];
        // See queueByStore: play can block long on a cold player; issue it off-queue.
        dispatch_async(dispatch_get_global_queue(QOS_CLASS_USER_INITIATED, 0), ^{
            [player play];
        });
    } else if ([mode isEqualToString:@"append"]) {
        MPMusicPlayerMediaItemQueueDescriptor *descriptor =
            [[MPMusicPlayerMediaItemQueueDescriptor alloc] initWithItemCollection:collection];
        [player appendQueueDescriptor:descriptor];
    } else if ([mode isEqualToString:@"next"]) {
        MRFail(@"mode \"next\" is not supported in 0.1");
    } else {
        MRFail(@"unknown mode \"%@\"", mode);
    }

    // Light response, no MRStatusDict (see queueByStore).
    NSMutableDictionary *data = [@{@"queued": @(songs.count), @"mode": mode} mutableCopy];
    if (matched.length > 0) data[@"matched"] = matched;
    if (others.count > 0) data[@"others"] = others;
    return data;
}

@end

#import <objc/runtime.h>

static NSString *const kMusicRemoteAddonDomain = @"com.saihgupr.musicremote.addon";
static NSString *const kMusicRemoteAutoClearQueueKey = @"autoClearQueue";
static const void *kMRClearHandlerKey = &kMRClearHandlerKey;

static BOOL MRAutoClearQueueEnabled(void) {
    NSArray<NSString *> *paths = @[
        @"/var/jb/var/mobile/Library/Preferences/com.saihgupr.musicremote.addon.plist",
        @"/var/mobile/Library/Preferences/com.saihgupr.musicremote.addon.plist",
    ];
    for (NSString *path in paths) {
        NSDictionary *prefs = [NSDictionary dictionaryWithContentsOfFile:path];
        if (!prefs) continue;
        id value = prefs[kMusicRemoteAutoClearQueueKey];
        if ([value isKindOfClass:[NSNumber class]]) {
            return [value boolValue];
        }
        return NO;
    }

    CFStringRef domain = (__bridge CFStringRef)kMusicRemoteAddonDomain;
    CFStringRef key = (__bridge CFStringRef)kMusicRemoteAutoClearQueueKey;
    CFPreferencesAppSynchronize(domain);
    CFTypeRef value = CFPreferencesCopyAppValue(key, domain);
    if (!value) return NO;
    BOOL enabled = NO;
    if (CFGetTypeID(value) == CFBooleanGetTypeID()) {
        enabled = CFBooleanGetValue((CFBooleanRef)value);
    } else if (CFGetTypeID(value) == CFNumberGetTypeID()) {
        int raw = 0;
        if (CFNumberGetValue((CFNumberRef)value, kCFNumberIntType, &raw)) {
            enabled = (raw != 0);
        }
    }
    CFRelease(value);
    return enabled;
}

static NSBundle *MRMusicApplicationBundle(void) {
    static NSBundle *bundle = nil;
    static dispatch_once_t onceToken;
    dispatch_once(&onceToken, ^{
        bundle = [NSBundle bundleWithIdentifier:@"com.apple.MusicApplication"];
        if (!bundle) {
            NSString *path = [[NSBundle mainBundle].bundlePath
                stringByAppendingPathComponent:@"Frameworks/MusicApplication.framework"];
            bundle = [NSBundle bundleWithPath:path];
        }
    });
    return bundle;
}

static UIAlertAction *MRClearQueueActionForAlert(UIAlertController *alert) {
    if (![alert isKindOfClass:[UIAlertController class]]) return nil;
    if (alert.message.length == 0) return nil;

    NSBundle *bundle = MRMusicApplicationBundle();
    if (!bundle) return nil;

    NSString *promptKey = @"CLEAR_UP_NEXT_QUESTION";
    NSString *clearKey = @"UP_NEXT_CLEAR_CONFIRM";
    NSString *keepKey = @"UP_NEXT_KEEP_UP_NEXT";

    NSString *prompt = [bundle localizedStringForKey:promptKey value:nil table:@"Music"];
    NSString *clearTitle = [bundle localizedStringForKey:clearKey value:nil table:@"Music"];
    NSString *keepTitle = [bundle localizedStringForKey:keepKey value:nil table:@"Music"];

    if (prompt.length == 0 || [prompt isEqualToString:promptKey]) return nil;
    if (clearTitle.length == 0 || [clearTitle isEqualToString:clearKey]) return nil;
    if (keepTitle.length == 0 || [keepTitle isEqualToString:keepKey]) return nil;
    if (![alert.message isEqualToString:prompt]) return nil;

    UIAlertAction *clearAction = nil;
    BOOL foundKeep = NO;
    for (UIAlertAction *action in alert.actions) {
        if ([action.title isEqualToString:clearTitle]) {
            clearAction = action;
        } else if ([action.title isEqualToString:keepTitle]) {
            foundKeep = YES;
        }
    }
    if (!foundKeep || !clearAction || !clearAction.enabled) return nil;
    return clearAction;
}

%group MusicApp

%hook UIAlertAction

+ (instancetype)actionWithTitle:(NSString *)title
                          style:(UIAlertActionStyle)style
                        handler:(void (^)(UIAlertAction *action))handler {
    UIAlertAction *action = %orig;
    if (action && handler && title.length > 0) {
        NSBundle *bundle = MRMusicApplicationBundle();
        NSString *clearKey = @"UP_NEXT_CLEAR_CONFIRM";
        NSString *clearTitle = [bundle localizedStringForKey:clearKey value:nil table:@"Music"];
        if (clearTitle.length > 0 && ![clearTitle isEqualToString:clearKey] &&
            [title isEqualToString:clearTitle]) {
            objc_setAssociatedObject(action, kMRClearHandlerKey, handler, OBJC_ASSOCIATION_COPY_NONATOMIC);
        }
    }
    return action;
}

%end

%hook UIViewController

- (void)presentViewController:(UIViewController *)viewControllerToPresent
                     animated:(BOOL)flag
                   completion:(void (^)(void))completion {
    if (MRAutoClearQueueEnabled() && [viewControllerToPresent isKindOfClass:[UIAlertController class]]) {
        UIAlertAction *clearAction = MRClearQueueActionForAlert((UIAlertController *)viewControllerToPresent);
        void (^handler)(UIAlertAction *) = clearAction
            ? objc_getAssociatedObject(clearAction, kMRClearHandlerKey)
            : nil;
        if (handler) {
            if (completion) completion();
            dispatch_async(dispatch_get_main_queue(), ^{
                handler(clearAction);
            });
            return;
        }
    }
    %orig;
}

%end

%end

%ctor {
    NSString *bundleID = [[NSBundle mainBundle] bundleIdentifier];
    if ([bundleID caseInsensitiveCompare:@"com.apple.Music"] == NSOrderedSame) {
        %init(MusicApp);
    } else if ([bundleID caseInsensitiveCompare:@"com.apple.springboard"] == NSOrderedSame) {
        [[MRBridge sharedBridge] start];
    }
}
