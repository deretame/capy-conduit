#pragma once

// Umbrella header for capy-conduit.

#if defined(__has_include)
    #if __has_include(<capy_conduit/config.hpp>)
        #include <capy_conduit/config.hpp>
    #endif
#endif

#include <capy_conduit/channel_concepts.hpp>
#include <capy_conduit/channels/broadcast.hpp>
#include <capy_conduit/channels/mpsc.hpp>
#include <capy_conduit/channels/oneshot.hpp>
#include <capy_conduit/channels/watch.hpp>
#include <capy_conduit/error.hpp>
#include <capy_conduit/stream/async_stream.hpp>

#if defined(CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE) && CAPY_CONDUIT_ENABLE_CONCURRENTQUEUE
    #include <capy_conduit/channels/mpsc_lockfree.hpp>
#endif
