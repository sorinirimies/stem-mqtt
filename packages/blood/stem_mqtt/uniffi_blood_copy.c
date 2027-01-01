/* Copy only between a live UniFFI RustBuffer and a borrowed Blood slice.
 * Ownership and length checks are performed by the generated Blood wrappers. */
#include <stdint.h>
#include <stddef.h>
#include <string.h>

void uniffi_blood_copy_to(uint64_t address, const uint8_t *source, size_t length) {
    if (length != 0) memcpy((void *)(uintptr_t)address, source, length);
}

void uniffi_blood_copy_from(uint64_t address, uint8_t *destination, size_t length) {
    if (length != 0) memcpy(destination, (const void *)(uintptr_t)address, length);
}
