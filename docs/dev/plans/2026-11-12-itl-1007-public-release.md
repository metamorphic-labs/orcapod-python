# ITL-1007: make the repository ready for public release from nauticalab

The 2026-11-12 release plan scoped identifier cleanup separately. It removed the
workshop tool, tests and plan, with the originals preserved in git history. The
repository retained its URLs, workflow guards, lint workflow and release instructions.

Facts checked: nauticalab main is 61d0f18e, an ancestor of our main; nauticalab has `tests.yml`,
deleted on our main by 07e5a2ea (#267), so a fast-forward push deletes it.

Order: undo scrub -> drop guard -> remove workshop plan -> instructions and fragment -> full
suite on 3.11/3.12/3.13 -> push once -> CodeRabbit.
