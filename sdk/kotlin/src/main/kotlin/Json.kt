package dev.cairn

/** The small JSON subset the SDK needs, so it has no dependencies. */
object Json {
    fun encode(value: Any?): String = buildString { write(value) }

    private fun StringBuilder.write(v: Any?) {
        when (v) {
            null -> append("null")
            is Boolean -> append(v)
            is Number -> {
                require(v.toDouble().isFinite()) { "JSON has no NaN or infinity" }
                append(v)
            }
            is String -> quote(v)
            is Map<*, *> -> {
                append('{')
                v.entries.forEachIndexed { i, (key, item) ->
                    if (i > 0) append(',')
                    quote(key.toString())
                    append(':')
                    write(item)
                }
                append('}')
            }
            is Iterable<*> -> {
                append('[')
                v.forEachIndexed { i, item ->
                    if (i > 0) append(',')
                    write(item)
                }
                append(']')
            }
            else -> throw IllegalArgumentException("cannot encode ${v::class}")
        }
    }

    private fun StringBuilder.quote(s: String) {
        append('"')
        for (c in s) {
            when {
                c == '"' || c == '\\' -> append('\\').append(c)
                c < ' ' -> append("\\u%04x".format(c.code))
                else -> append(c)
            }
        }
        append('"')
    }

    fun decode(text: String): Any? = Parser(text).value()

    private class Parser(val s: String) {
        var i = 0

        fun peek(): Char {
            while (i < s.length && s[i].isWhitespace()) i++
            require(i < s.length) { "unexpected end of JSON" }
            return s[i]
        }

        fun expect(c: Char) {
            require(peek() == c) { "expected $c at $i" }
            i++
        }

        fun value(): Any? = when (peek()) {
            '{' -> obj()
            '[' -> list()
            '"' -> string()
            't' -> word("true", true)
            'f' -> word("false", false)
            'n' -> word("null", null)
            else -> number()
        }

        fun word(w: String, v: Any?): Any? {
            require(s.startsWith(w, i)) { "bad literal at $i" }
            i += w.length
            return v
        }

        fun number(): Double {
            val start = i
            while (i < s.length && s[i] in "+-.eE0123456789") i++
            return s.substring(start, i).toDouble()
        }

        fun string(): String {
            expect('"')
            val out = StringBuilder()
            while (s[i] != '"') {
                if (s[i] == '\\') {
                    i++
                    when (val e = s[i]) {
                        'n' -> out.append('\n')
                        't' -> out.append('\t')
                        'r' -> out.append('\r')
                        'b' -> out.append('\b')
                        'f' -> out.append('\u000c')
                        'u' -> {
                            out.append(s.substring(i + 1, i + 5).toInt(16).toChar())
                            i += 4
                        }
                        else -> out.append(e)
                    }
                } else {
                    out.append(s[i])
                }
                i++
            }
            i++
            return out.toString()
        }

        fun obj(): Map<String, Any?> {
            expect('{')
            val out = LinkedHashMap<String, Any?>()
            while (peek() != '}') {
                val key = string()
                expect(':')
                out[key] = value()
                if (peek() == ',') i++
            }
            i++
            return out
        }

        fun list(): List<Any?> {
            expect('[')
            val out = ArrayList<Any?>()
            while (peek() != ']') {
                out.add(value())
                if (peek() == ',') i++
            }
            i++
            return out
        }
    }
}
