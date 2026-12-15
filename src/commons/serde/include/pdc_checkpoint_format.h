#ifndef PDC_CHECKPOINT_FORMAT_H
#define PDC_CHECKPOINT_FORMAT_H

#include <string.h>

/**
 * Shared PDC metadata checkpoint format identifiers.
 * Used by the server (BULKI checkpoint write/restart) and offline tools.
 */

/* PDC checkpoint version management */
#define PDC_CHECKPOINT_MAGIC_2026 "PDC26.03" /* Year 2026, month 03 */
#define PDC_CHECKPOINT_MAGIC_2027 "PDC27.01" /* Year 2027, month 01 */

#define PDC_CHECKPOINT_MAGIC_LEN           8 /* All must be same length */
#define PDC_CHECKPOINT_MAGIC_CURRENT       PDC_CHECKPOINT_MAGIC_2026
#define PDC_CHECKPOINT_VERSION_MATCH(m, v) (strncmp((m), (v), 8) == 0)

#endif /* PDC_CHECKPOINT_FORMAT_H */
