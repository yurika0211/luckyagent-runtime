# OpenUI catalog

Server-side names for structured assistant replies. This package validates
trees; it does not draw pixels.

Allowed types: `Table`, `Chart`, `List`, `Actions`, `Image`, `Svg`,
`Citation`, `Map`, `Markdown`, `Html`, `WebWidget`.

`Html` and `WebWidget` carry self-contained inline pages. Their body may be
supplied in any one non-blank string prop: `html`, `markup`, `source`, or
`content`. Optional props such as `title`, `caption`, `base_url`,
`allow_external_images`, `state`, and `data_patch` are preserved. A node with
none of the four body fields, or only blank/non-string content, is dropped.

`Actions` is `mutate`; the rest are `inspect`. Unknown components are
dropped. An empty remaining tree is not an error — callers keep Markdown.

Wire events live in luckyagent-api: `ui_delta` (patch) and `ui_action`
(intent, not tool execution). Android implements the same names in Compose.
