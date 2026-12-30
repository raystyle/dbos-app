def main [job_path: path] {
    let job = open $job_path
    let html = open --raw $job.local_path

    let title = if ($html | parse --regex '<title[^>]*>(?P<t>[^<]*)</title>' | length) > 0 {
        $html | parse --regex '<title[^>]*>(?P<t>[^<]*)</title>' | first | get t | str trim
    } else {
        ''
    }

    let text = $html
        | str replace --all --regex '(?s)<script[^>]*>.*?</script>' ' '
        | str replace --all --regex '(?s)<style[^>]*>.*?</style>' ' '
        | str replace --all --regex '(?s)<!--.*?-->' ' '
        | str replace --all --regex '<br[^>]*>' "\n"
        | str replace --all --regex '</p>' "\n"
        | str replace --all --regex '</div>' "\n"
        | str replace --all --regex '(?s)<[^>]+>' ' '
        | str replace --all --regex '&nbsp;' ' '
        | str replace --all --regex '&amp;' '&'
        | str replace --all --regex '&lt;' '<'
        | str replace --all --regex '&gt;' '>'
        | str replace --all --regex '&quot;' '"'
        | str replace --all --regex '&#39;' "'"
        | str replace --all --regex '\r' ''
        | str replace --all --regex '\n{3,}' "\n\n"
        | str replace --all --regex '[ \t]{2,}' ' '
        | str trim

    {title: $title, text: $text, chars: ($text | str length)} | to json
}
