/*
 * mruby's gc.c plus one accessor that needs its private definitions (RVALUE,
 * the heap page size, the dead-object test). The build compiles this file in
 * place of mruby/src/gc.c, so the object layout used below is exactly the
 * collector's own.
 */

#include "../mruby/src/gc.c"

/* Whether `p` is a live object of type `tt` in one of this VM's heap pages.
 * Only pages still linked into the heap are searched, so a pointer to a freed
 * page or a swept slot reports dead without being dereferenced.
 *
 * While a collection marks, an object it has not reached yet has the color
 * that the sweep frees, yet nothing is freed before marking ends and the
 * object may still be referenced. It is marked here, as mruby's write barrier
 * marks a value stored during marking, and reported live: it survives this
 * cycle. Leaving it unmarked would not do, even when a call then roots it:
 * the arena is scanned only when marking starts. */
int cabby_heap_object_live(mrb_state *mrb, const struct RBasic *p, enum mrb_vtype tt);

int cabby_heap_object_live(mrb_state *mrb, const struct RBasic *p, enum mrb_vtype tt) {
  mrb_heap_page *page;
  uintptr_t addr = (uintptr_t)p;

  for (page = mrb->gc.heaps; page != NULL; page = page->next) {
    uintptr_t base = (uintptr_t)objects(page);
    uintptr_t end = base + sizeof(RVALUE) * MRB_HEAP_PAGE_SIZE;
    if (addr < base || addr >= end) {
      continue;
    }
    if ((addr - base) % sizeof(RVALUE) != 0) {
      return 0;
    }
    if (p->tt != tt) {
      return 0;
    }
    if (mrb->gc.state == MRB_GC_STATE_MARK && is_dead(&mrb->gc, p)) {
      mrb_gc_mark(mrb, (struct RBasic *)p);
      return 1;
    }
    return !is_dead(&mrb->gc, p);
  }
  return 0;
}
