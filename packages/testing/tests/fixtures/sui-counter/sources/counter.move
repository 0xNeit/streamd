module counter::counter;

use sui::event;

public struct Bumped has copy, drop { value: u64 }

public fun bump(value: u64) {
    event::emit(Bumped { value });
}
