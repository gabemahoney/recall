package namematch

// Double Metaphone, written for this package from the published
// description of the algorithm: Lawrence Philips, "The Double Metaphone
// Search Algorithm", C/C++ Users Journal, June 2000. No code is copied
// from any other implementation.
//
// The algorithm maps a word to a primary and an alternate phonetic code
// over a small consonant alphabet ("0" stands for the "th" sound and "X"
// for "sh"/"ch"). The alternate starts equal to the primary and diverges
// only where a rule gives two pronunciations. Both codes are cut to
// metaphoneMaxLen characters. Letters outside A–Z (other scripts, digits,
// punctuation) produce nothing, so a string with no codeable letters
// yields two empty codes. The input is a lookup form, which is already
// case-folded and free of combining accents (namenorm.Lookup); a–z are
// upper-cased here and every other code point is kept only as a
// non-letter, so a space still separates words for the rules that look
// for one ("VAN ", "SAN "). As in the published description, the word is
// padded with blanks so that a rule looking past its end sees a blank:
// "VAN " matches "van" alone, and "-ier " matches a final "-ier".

// metaphoneMaxLen is the algorithm's standard maximum code length.
const metaphoneMaxLen = 4

// DoubleMetaphone returns the primary and alternate Double Metaphone
// codes of a lookup form. When the algorithm finds no second
// pronunciation the alternate equals the primary. Both are empty when s
// has no codeable (A–Z) letters. The result depends only on s.
func DoubleMetaphone(s string) (primary, alternate string) {
	var m metaphone
	m.init(s)
	m.run()
	return truncate(m.primary), truncate(m.alternate)
}

func truncate(code []byte) string {
	if len(code) > metaphoneMaxLen {
		code = code[:metaphoneMaxLen]
	}
	return string(code)
}

// metaphonePad is the number of blanks appended to the word.
const metaphonePad = 5

type metaphone struct {
	w         []rune // upper-cased input followed by metaphonePad blanks
	last      int    // index of the last code point of the input
	slavo     bool   // Slavo-Germanic spelling (W, K, CZ or WITZ present)
	primary   []byte
	alternate []byte
	buf       [2][2 * metaphoneMaxLen]byte // backing for the two codes
}

func (m *metaphone) init(s string) {
	m.w = make([]rune, 0, len(s)+metaphonePad)
	for _, r := range s {
		if r >= 'a' && r <= 'z' {
			r = r - 'a' + 'A'
		}
		m.w = append(m.w, r)
	}
	m.last = len(m.w) - 1
	for range metaphonePad {
		m.w = append(m.w, ' ')
	}
	m.primary, m.alternate = m.buf[0][:0], m.buf[1][:0]
	for i, r := range m.w[:m.last+1] {
		if r == 'W' || r == 'K' || (r == 'C' && m.at(i+1) == 'Z') {
			m.slavo = true // W, K, CZ (WITZ contains W)
			break
		}
	}
}

// at is the code point at i (a blank in the padding), or 0 outside the
// padded word.
func (m *metaphone) at(i int) rune {
	if i < 0 || i >= len(m.w) {
		return 0
	}
	return m.w[i]
}

// is reports whether the n code points starting at i equal one of opts.
// A window that does not fit inside the padded word never matches.
func (m *metaphone) is(i, n int, opts ...string) bool {
	if i < 0 || i+n > len(m.w) {
		return false
	}
	win := m.w[i : i+n]
	for _, o := range opts {
		if equalASCII(win, o) {
			return true
		}
	}
	return false
}

// equalASCII reports whether the code points in w spell the ASCII string
// o; every rule literal is ASCII.
func equalASCII(w []rune, o string) bool {
	if len(w) != len(o) {
		return false
	}
	for k := range w {
		if w[k] != rune(o[k]) {
			return false
		}
	}
	return true
}

func (m *metaphone) vowel(i int) bool {
	switch m.at(i) {
	case 'A', 'E', 'I', 'O', 'U', 'Y':
		return true
	}
	return false
}

// add appends p to the primary and a to the alternate.
func (m *metaphone) add(p, a string) {
	m.primary = append(m.primary, p...)
	m.alternate = append(m.alternate, a...)
}

// add1 appends the same string to both codes.
func (m *metaphone) add1(s string) { m.add(s, s) }

func (m *metaphone) done() bool {
	return len(m.primary) >= metaphoneMaxLen && len(m.alternate) >= metaphoneMaxLen
}

// germanic reports the "obviously Germanic" spellings several rules test.
func (m *metaphone) germanic() bool {
	return m.is(0, 4, "VAN ", "VON ") || m.is(0, 3, "SCH")
}

func (m *metaphone) run() {
	i := 0
	// A silent first letter: GN-, KN-, PN-, WR-, PS-.
	if m.is(0, 2, "GN", "KN", "PN", "WR", "PS") {
		i = 1
	}
	// An initial X sounds as Z ("Xavier").
	if m.at(0) == 'X' {
		m.add1("S")
		i = 1
	}
	for i <= m.last && !m.done() {
		switch m.at(i) {
		case 'A', 'E', 'I', 'O', 'U', 'Y':
			if i == 0 {
				m.add1("A") // every initial vowel maps to A
			}
			i++
		case 'B':
			m.add1("P")
			i = m.skipDouble(i, 'B')
		case 'C':
			i = m.c(i)
		case 'D':
			i = m.d(i)
		case 'F':
			m.add1("F")
			i = m.skipDouble(i, 'F')
		case 'G':
			i = m.g(i)
		case 'H':
			// H is coded only before a vowel, and only at the start of
			// the word or after a vowel.
			if (i == 0 || m.vowel(i-1)) && m.vowel(i+1) {
				m.add1("H")
				i += 2
			} else {
				i++
			}
		case 'J':
			i = m.j(i)
		case 'K':
			m.add1("K")
			i = m.skipDouble(i, 'K')
		case 'L':
			i = m.l(i)
		case 'M':
			m.add1("M")
			if m.at(i+1) == 'M' || (m.is(i-1, 3, "UMB") && (i+1 == m.last || m.is(i+2, 2, "ER"))) {
				i += 2 // "dumb", "thumb", "dumber"
			} else {
				i++
			}
		case 'N':
			m.add1("N")
			i = m.skipDouble(i, 'N')
		case 'P':
			if m.at(i+1) == 'H' {
				m.add1("F")
				i += 2
			} else {
				m.add1("P")
				if m.is(i+1, 1, "P", "B") {
					i += 2 // "Campbell", "raspberry"
				} else {
					i++
				}
			}
		case 'Q':
			m.add1("K")
			i = m.skipDouble(i, 'Q')
		case 'R':
			// French final "-ier" ("Rogier"): silent in the primary only.
			if i == m.last && !m.slavo && m.is(i-2, 2, "IE") && !m.is(i-4, 2, "ME", "MA") {
				m.add("", "R")
			} else {
				m.add1("R")
			}
			i = m.skipDouble(i, 'R')
		case 'S':
			i = m.s(i)
		case 'T':
			i = m.t(i)
		case 'V':
			m.add1("F")
			i = m.skipDouble(i, 'V')
		case 'W':
			i = m.wRule(i)
		case 'X':
			i = m.x(i)
		case 'Z':
			i = m.z(i)
		default:
			i++ // not a codeable letter
		}
	}
}

// skipDouble advances past the letter at i and past a repeat of it.
func (m *metaphone) skipDouble(i int, r rune) int {
	if m.at(i+1) == r {
		return i + 2
	}
	return i + 1
}

func (m *metaphone) c(i int) int {
	switch {
	case m.cGermanicK(i):
		// Various Germanic "-ach-" spellings ("Bacher", "Macher").
		m.add1("K")
		return i + 2
	case i == 0 && m.is(i, 6, "CAESAR"):
		m.add1("S")
		return i + 2
	case m.is(i, 2, "CH"):
		return m.ch(i)
	case m.is(i, 2, "CZ") && !m.is(i-2, 4, "WICZ"):
		m.add("S", "X") // "Czerny"
		return i + 2
	case m.is(i+1, 3, "CIA"):
		m.add1("X") // "focaccia"
		return i + 3
	case m.is(i, 2, "CC") && !(i == 1 && m.at(0) == 'M'):
		// A double C, but not "McClelland".
		if m.is(i+2, 1, "I", "E", "H") && !m.is(i+2, 2, "HU") {
			if (i == 1 && m.at(0) == 'A') || m.is(i-1, 5, "UCCEE", "UCCES") {
				m.add1("KS") // "accident", "accede", "succeed"
			} else {
				m.add1("X") // "bacci", "bertucci"
			}
			return i + 3
		}
		m.add1("K") // "mycc", "bacchus"
		return i + 2
	case m.is(i, 2, "CK", "CG", "CQ"):
		m.add1("K")
		return i + 2
	case m.is(i, 2, "CI", "CE", "CY"):
		if m.is(i, 3, "CIO", "CIE", "CIA") {
			m.add("S", "X") // Italian
		} else {
			m.add1("S")
		}
		return i + 2
	default:
		m.add1("K")
		switch {
		case m.is(i+1, 2, " C", " Q", " G"):
			return i + 3 // "Mac Caffrey", "Mac Gregor"
		case m.is(i+1, 1, "C", "K", "Q") && !m.is(i+1, 2, "CE", "CI"):
			return i + 2
		default:
			return i + 1
		}
	}
}

// cGermanicK is the "-ach-" rule: a C read as K after a consonant and
// "A", unless an I or E follows (except in "Bacher" and "Macher"), and the
// initial "CHIA" of "Chianti".
func (m *metaphone) cGermanicK(i int) bool {
	if m.is(i, 4, "CHIA") {
		return true
	}
	if i <= 1 || m.vowel(i-2) || !m.is(i-1, 3, "ACH") {
		return false
	}
	next := m.at(i + 2)
	return (next != 'I' && next != 'E') || m.is(i-2, 6, "BACHER", "MACHER")
}

func (m *metaphone) ch(i int) int {
	switch {
	case i > 0 && m.is(i, 4, "CHAE"):
		m.add("K", "X") // "Michael"
	case i == 0 && (m.is(i+1, 5, "HARAC", "HARIS") || m.is(i+1, 3, "HOR", "HYM", "HIA", "HEM")) && !m.is(0, 5, "CHORE"):
		m.add1("K") // Greek roots: "chemistry", "chorus"
	case m.germanic() ||
		m.is(i-2, 6, "ORCHES", "ARCHIT", "ORCHID") ||
		m.is(i+2, 1, "T", "S") ||
		((m.is(i-1, 1, "A", "O", "U", "E") || i == 0) &&
			m.is(i+2, 1, "L", "R", "N", "M", "B", "H", "F", "V", "W", " ")):
		m.add1("K") // Germanic or Greek "ch" read as "kh"
	case i > 0:
		if m.is(0, 2, "MC") {
			m.add1("K") // "McHugh"
		} else {
			m.add("X", "K")
		}
	default:
		m.add1("X")
	}
	return i + 2
}

func (m *metaphone) d(i int) int {
	switch {
	case m.is(i, 2, "DG"):
		if m.is(i+2, 1, "I", "E", "Y") {
			m.add1("J") // "edge"
			return i + 3
		}
		m.add1("TK") // "Edgar"
		return i + 2
	case m.is(i, 2, "DT", "DD"):
		m.add1("T")
		return i + 2
	default:
		m.add1("T")
		return i + 1
	}
}

func (m *metaphone) g(i int) int {
	switch {
	case m.at(i+1) == 'H':
		return m.gh(i)
	case m.at(i+1) == 'N':
		switch {
		case i == 1 && m.vowel(0) && !m.slavo:
			m.add("KN", "N")
		case !m.is(i+2, 2, "EY") && m.at(i+1) != 'Y' && !m.slavo:
			m.add("N", "KN")
		default:
			m.add1("KN")
		}
		return i + 2
	case m.is(i+1, 2, "LI") && !m.slavo:
		m.add("KL", "L") // "Tagliaro"
		return i + 2
	case i == 0 && (m.at(i+1) == 'Y' || m.is(i+1, 2, "ES", "EP", "EB", "EL", "EY", "IB", "IL", "IN", "IE", "EI", "ER")):
		m.add("K", "J") // initial "ges-", "gep-", "gel-", "gie-"
		return i + 2
	case (m.is(i+1, 2, "ER") || m.at(i+1) == 'Y') &&
		!m.is(0, 6, "DANGER", "RANGER", "MANGER") &&
		!m.is(i-1, 1, "E", "I") &&
		!m.is(i-1, 3, "RGY", "OGY"):
		m.add("K", "J") // "-ger-", "-gy-"
		return i + 2
	case m.is(i+1, 1, "E", "I", "Y") || m.is(i-1, 4, "AGGI", "OGGI"):
		switch {
		case m.germanic() || m.is(i+1, 2, "ET"):
			m.add1("K")
		case m.is(i+1, 4, "IER "):
			m.add1("J") // always soft before a French "-ier" ending
		default:
			m.add("J", "K")
		}
		return i + 2
	case m.at(i+1) == 'G':
		m.add1("K")
		return i + 2
	default:
		m.add1("K")
		return i + 1
	}
}

func (m *metaphone) gh(i int) int {
	switch {
	case i > 0 && !m.vowel(i-1):
		m.add1("K")
	case i == 0:
		if m.at(i+2) == 'I' {
			m.add1("J") // "Ghislane"
		} else {
			m.add1("K") // "Ghana"
		}
	case (i > 1 && m.is(i-2, 1, "B", "H", "D")) ||
		(i > 2 && m.is(i-3, 1, "B", "H", "D")) ||
		(i > 3 && m.is(i-4, 1, "B", "H")):
		// Silent: "Hugh", "bough", "broughton".
	case i > 2 && m.at(i-1) == 'U' && m.is(i-3, 1, "C", "G", "L", "R", "T"):
		m.add1("F") // "laugh", "cough", "tough"
	case i > 0 && m.at(i-1) != 'I':
		m.add1("K")
	}
	return i + 2
}

func (m *metaphone) j(i int) int {
	if m.is(i, 4, "JOSE") || m.is(0, 4, "SAN ") {
		// Spanish: "Jose", "San Jacinto".
		if (i == 0 && m.at(i+4) == ' ') || m.is(0, 4, "SAN ") {
			m.add1("H")
		} else {
			m.add("J", "H")
		}
		return i + 1
	}
	switch {
	case i == 0:
		m.add("J", "A") // "Jankelowicz" / "Yankelovich"
	case m.vowel(i-1) && !m.slavo && (m.at(i+1) == 'A' || m.at(i+1) == 'O'):
		m.add("J", "H") // Spanish "bajador"
	case i == m.last:
		m.add("J", "")
	case !m.is(i+1, 1, "L", "T", "K", "S", "N", "M", "B", "Z") && !m.is(i-1, 1, "S", "K", "L"):
		m.add1("J")
	}
	return m.skipDouble(i, 'J')
}

func (m *metaphone) l(i int) int {
	if m.at(i+1) != 'L' {
		m.add1("L")
		return i + 1
	}
	// Spanish "-illo", "-illa", "-alle": the L is silent in the
	// alternate.
	if (i == m.last-2 && m.is(i-1, 4, "ILLO", "ILLA", "ALLE")) ||
		((m.is(m.last-1, 2, "AS", "OS") || m.is(m.last, 1, "A", "O")) && m.is(i-1, 4, "ALLE")) {
		m.add("L", "")
	} else {
		m.add1("L")
	}
	return i + 2
}

func (m *metaphone) s(i int) int {
	switch {
	case m.is(i-1, 3, "ISL", "YSL"):
		return i + 1 // silent: "island", "isle", "carlisle"
	case i == 0 && m.is(i, 5, "SUGAR"):
		m.add("X", "S")
		return i + 1
	case m.is(i, 2, "SH"):
		if m.is(i+1, 4, "HEIM", "HOEK", "HOLM", "HOLZ") {
			m.add1("S") // Germanic
		} else {
			m.add1("X")
		}
		return i + 2
	case m.is(i, 3, "SIO", "SIA") || m.is(i, 4, "SIAN"):
		// Italian and Armenian.
		if m.slavo {
			m.add1("S")
		} else {
			m.add("S", "X")
		}
		return i + 3
	case (i == 0 && m.is(i+1, 1, "M", "N", "L", "W")) || m.is(i+1, 1, "Z"):
		// German and anglicized forms ("Smith" / "Schmidt"), Slavic "-sz-".
		m.add("S", "X")
		if m.is(i+1, 1, "Z") {
			return i + 2
		}
		return i + 1
	case m.is(i, 2, "SC"):
		return m.sc(i)
	default:
		if i == m.last && m.is(i-2, 2, "AI", "OI") {
			m.add("", "S") // French: "Resnais", "Artois"
		} else {
			m.add1("S")
		}
		if m.is(i+1, 1, "S", "Z") {
			return i + 2
		}
		return i + 1
	}
}

func (m *metaphone) sc(i int) int {
	switch {
	case m.at(i+2) == 'H':
		switch {
		case m.is(i+3, 2, "ER", "EN"):
			m.add("X", "SK") // Dutch: "Schermerhorn", "Schenker"
		case m.is(i+3, 2, "OO", "UY", "ED", "EM"):
			m.add1("SK") // Dutch: "school", "schooner"
		case i == 0 && !m.vowel(3) && m.at(3) != 'W':
			m.add("X", "S") // "Schlesinger"
		default:
			m.add1("X")
		}
	case m.is(i+2, 1, "I", "E", "Y"):
		m.add1("S")
	default:
		m.add1("SK")
	}
	return i + 3
}

func (m *metaphone) t(i int) int {
	switch {
	case m.is(i, 4, "TION"):
		m.add1("X")
		return i + 3
	case m.is(i, 3, "TIA", "TCH"):
		m.add1("X")
		return i + 3
	case m.is(i, 2, "TH") || m.is(i, 3, "TTH"):
		if m.is(i+2, 2, "OM", "AM") || m.germanic() {
			m.add1("T") // "Thomas", "Thames", Germanic
		} else {
			m.add("0", "T")
		}
		return i + 2
	default:
		m.add1("T")
		if m.is(i+1, 1, "T", "D") {
			return i + 2
		}
		return i + 1
	}
}

func (m *metaphone) wRule(i int) int {
	if m.is(i, 2, "WR") {
		m.add1("R") // also inside a word
		return i + 2
	}
	if i == 0 && (m.vowel(i+1) || m.is(i, 2, "WH")) {
		if m.vowel(i + 1) {
			m.add("A", "F") // "Wasserman" / "Vasserman"
		} else {
			m.add1("A") // "Uomo" / "Womo"
		}
		// No return: the rules below still apply to an initial W.
	}
	switch {
	case (i == m.last && m.vowel(i-1)) ||
		m.is(i-1, 5, "EWSKI", "EWSKY", "OWSKI", "OWSKY") ||
		m.is(0, 3, "SCH"):
		m.add("", "F") // "Arnow" / "Arnoff"
		return i + 1
	case m.is(i, 4, "WICZ", "WITZ"):
		m.add("TS", "FX") // Polish: "Filipowicz"
		return i + 4
	default:
		return i + 1
	}
}

// x handles a non-initial X; an initial X is handled before the loop.
func (m *metaphone) x(i int) int {
	// French final "-iaux", "-eaux", "-aux", "-oux" is silent.
	if !(i == m.last && (m.is(i-3, 3, "IAU", "EAU") || m.is(i-2, 2, "AU", "OU"))) {
		m.add1("KS")
	}
	if m.is(i+1, 1, "C", "X") {
		return i + 2
	}
	return i + 1
}

func (m *metaphone) z(i int) int {
	if m.at(i+1) == 'H' {
		m.add1("J") // Chinese pinyin: "Zhao"
		return i + 2
	}
	if m.is(i+1, 2, "ZO", "ZI", "ZA") || (m.slavo && i > 0 && m.at(i-1) != 'T') {
		m.add("S", "TS")
	} else {
		m.add1("S")
	}
	return m.skipDouble(i, 'Z')
}
