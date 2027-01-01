/*
 * reader_quals.h — which expressions the reader may evaluate itself
 * (reader_quals.c).  Shared by both table faces, their planners and the
 * runtime join filter: none of them needs another's header for it.
 */
#ifndef LAKEHOUSE_READER_QUALS_H
#define LAKEHOUSE_READER_QUALS_H

#include "postgres.h"

#include "nodes/nodes.h"

extern bool lakehouse_safe_reader_predicate(Node *n);
extern bool lakehouse_safe_scan_predicate(Node *n);

#endif							/* LAKEHOUSE_READER_QUALS_H */
