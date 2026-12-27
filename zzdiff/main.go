// Command zzdiff sends random commands to two Redis servers,
// and reports where the replies or the data differ.
package main

import (
	"bufio"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
		"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

)

type conn struct {
	c net.Conn
	r *bufio.Reader
}

func dial(a string) *conn {
	for i := 0; i < 100; i++ {
		c, err := net.Dial("tcp", a)
		if err == nil {
			return &conn{c, bufio.NewReader(c)}
		}
		time.Sleep(100 * time.Millisecond)
	}
	panic("dial " + a)
}

func (c *conn) do(a ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(a))
	for _, x := range a {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(x), x)
	}
	c.c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.WriteString(c.c, b.String()); err != nil {
		return "IOERR " + err.Error()
	}
	return c.read(sortable(a))
}

func (c *conn) read(srt int) string {
	l, err := c.r.ReadString('\n')
	if err != nil {
		return "IOERR " + err.Error()
	}
	l = strings.TrimRight(l, "\r\n")
	if l == "" {
		return "EMPTY"
	}
	switch l[0] {
	case '$':
		n, _ := strconv.Atoi(l[1:])
		if n < 0 {
			return "nil"
		}
		b := make([]byte, n+2)
		io.ReadFull(c.r, b)
		return strconv.Quote(string(b[:n]))
	case '*':
		n, _ := strconv.Atoi(l[1:])
		if n < 0 {
			return "nilarray"
		}
		var o []string
		for i := 0; i < n; i++ {
			o = append(o, c.read(0))
		}
		if srt == 1 {
			sort.Strings(o)
		}
		if srt == 2 {
			var p []string
			for i := 0; i+1 < len(o); i += 2 {
				p = append(p, o[i]+"="+o[i+1])
			}
			sort.Strings(p)
			o = p
		}
		return "[" + strings.Join(o, " ") + "]"
	}
	return l
}

// replies with an undefined order
func sortable(a []string) int {
	switch strings.ToUpper(a[0]) {
	case "SMEMBERS", "SINTER", "SUNION", "SDIFF", "KEYS", "HKEYS", "HVALS":
		return 1
	case "HGETALL":
		return 2
	}
	return 0
}

var keyNames = []string{"a", "b", "c", "d"}

var pools = map[string][]string{
	"I": {"0", "1", "2", "3", "-1", "-2", "5", "10", "100", "-100", "x", "", "1.5", "+1", " 1", "01", "-0", "9223372036854775807", "-9223372036854775808", "9223372036854775808", "4294967296", "2147483648"},
	"F": {"0", "1", "2", "-1", "1.5", "3.25", "1e3", "inf", "-inf", "+inf", "x", "", " 1", "0x10", "1e400", "-0", "0.1", "nan", "3", "+5", "1e-5", "5."},
	"V": {"m", "n", "o", "p", "", "1", "2", "10", "1.5", "hello", "hello world", "\xff\x00a", "-5", "3.0", "M", "a\nb"},
	"B": {"-inf", "+inf", "inf", "0", "1", "2", "(1", "(2", "(-inf", "(inf", "x", "(", "1.5", "", "((1", "-1", "5", "(5", "nan"},
	"X": {"-", "+", "[m", "(m", "[n", "(o", "[", "(", "m", "", "[z", "[", "+inf"},
	"D": {"0-1", "1-0", "1-1", "1", "2-0", "2-5", "3", "5-0", "0-0", "10-1", "-", "+", "x", "1-x", "18446744073709551615-0", "2-*", "1-18446744073709551615"},
	"N": {"0", "1", "2", "3", "-1", "x", "10"},
}

func pick(r *rand.Rand, s []string) string { return s[r.Intn(len(s))] }

func gen(r *rand.Rand, prefix, t string) []string {
	var out []string
	for _, f := range strings.Fields(t) {
		rep := 1
		if strings.HasSuffix(f, "*") {
			f, rep = f[:len(f)-1], r.Intn(4)
		}
		if strings.HasSuffix(f, "?") {
			f, rep = f[:len(f)-1], r.Intn(2)
		}
		for i := 0; i < rep; i++ {
			for _, g := range strings.Split(f, "&") {
				if strings.Contains(g, "|") {
					g = pick(r, strings.Split(g, "|"))
				}
				if g == "K" {
					out = append(out, prefix+pick(r, keyNames))
				} else if p, ok := pools[g]; ok {
					if (g == "I" || g == "N") && r.Intn(3) > 0 {
						p = p[:7]
					}
					out = append(out, pick(r, p))
				} else {
					out = append(out, g)
				}
			}
		}
	}
	if r.Intn(40) == 0 && len(out) > 2 {
		out = out[:len(out)-1]
	}
	if r.Intn(40) == 0 {
		out = append(out, pick(r, pools["V"]))
	}
	return out
}

var fam = map[string][]string{
	"string": {"SET K V", "SET K V NX|XX|GET|KEEPTTL|nx NX|XX|GET?", "SET K V EX|PX|EXAT|PXAT I NX|XX|GET?", "SETNX K V", "SETEX K I V", "GET K", "GETSET K V", "GETDEL K", "GETEX K", "GETEX K PERSIST|EX&I|PX&100000|x", "MGET K K*", "MSET K&V K&V*", "MSETNX K&V K&V*", "APPEND K V", "STRLEN K", "GETRANGE K I I", "SETRANGE K N V", "INCR K", "DECR K", "INCRBY K I", "DECRBY K I", "INCRBYFLOAT K F", "SETBIT K N 0|1|2|x", "GETBIT K N", "BITCOUNT K", "BITCOUNT K I I BYTE|BIT|x?", "BITPOS K 0|1|2", "BITPOS K 0|1 I I? BYTE|BIT?", "BITOP AND|OR|XOR|NOT|DIFF|ANDOR|ONE|x K K K*", "LPUSH K V", "SET K 10|-5|9223372036854775807|1.5|abc"},
	"generic": {"SET K V", "LPUSH K V V*", "SADD K V V*", "ZADD K F&V F&V*", "HSET K V V", "DEL K K*", "UNLINK K K*", "EXISTS K K*", "TOUCH K K*", "EXPIRE K I NX|XX|GT|LT|x?", "EXPIRE K I GT|LT NX|XX", "PEXPIRE K 100000 NX|XX|GT|LT?", "EXPIREAT K I NX|XX|GT|LT?", "PERSIST K", "TYPE K", "RENAME K K", "RENAMENX K K", "COPY K K REPLACE?", "COPY K K DB 0 REPLACE?", "TTL K", "EXPIRETIME K", "DBSIZE", "ECHO V", "SORT K", "SORT K ALPHA DESC?", "SORT K LIMIT I I", "SORT K BY nosort", "SORT K STORE K", "SORT_RO K ALPHA"},
	"list": {"LPUSH K V V*", "RPUSH K V V*", "RPUSH K V V V", "LPUSHX K V V*", "RPUSHX K V V*", "LPOP K", "RPOP K", "LPOP K I", "RPOP K I", "LLEN K", "LRANGE K I I", "LINDEX K I", "LSET K I V", "LINSERT K BEFORE|AFTER|x V V", "LREM K I V", "LTRIM K I I", "RPOPLPUSH K K", "LMOVE K K LEFT|RIGHT|x LEFT|RIGHT", "LMPOP N K K* LEFT|RIGHT|x", "LMPOP N K K* LEFT|RIGHT COUNT I", "LPOS K V", "LPOS K V RANK|COUNT|MAXLEN|x I", "LPOS K V RANK I COUNT I MAXLEN I", "SET K V"},
	"hash": {"HSET K V V", "HSET K V V V V", "HSETNX K V V", "HMSET K V&V V&V*", "HGET K V", "HMGET K V V*", "HGETALL K", "HKEYS K", "HVALS K", "HLEN K", "HDEL K V V*", "HEXISTS K V", "HSTRLEN K V", "HINCRBY K V I", "HINCRBYFLOAT K V F", "HGETDEL K FIELDS N V V*", "HEXPIRE K 1000|0|-1|x NX|XX|GT|LT? FIELDS N V V*", "HPERSIST K FIELDS N V V*", "HTTL K FIELDS N V V*", "HSETEX K FNX|FXX? EX&1000|KEEPTTL? FIELDS N V&V V&V*", "HGETEX K PERSIST|EX&1000? FIELDS N V V*", "SET K V"},
	"set": {"SADD K V V*", "SADD K V V V", "SREM K V V*", "SCARD K", "SISMEMBER K V", "SMISMEMBER K V V*", "SMEMBERS K", "SMOVE K K V", "SINTER K K*", "SUNION K K*", "SDIFF K K*", "SINTERSTORE K K K*", "SUNIONSTORE K K K*", "SDIFFSTORE K K K*", "SINTERCARD N K K*", "SINTERCARD N K K LIMIT I", "SET K V"},
	"zset": {"ZADD K F&V F&V*", "ZADD K I&V I&V I&V", "ZADD K NX|XX|GT|LT|CH|INCR|x NX|XX|GT|LT|CH? F&V", "ZADD K 0&m 0&n 0&o 0&p", "ZINCRBY K F V", "ZREM K V V*", "ZCARD K", "ZCOUNT K B B", "ZLEXCOUNT K X X", "ZSCORE K V", "ZMSCORE K V V*", "ZRANK K V WITHSCORE?", "ZREVRANK K V WITHSCORE?", "ZRANGE K I I REV|WITHSCORES?", "ZRANGE K B B BYSCORE REV? LIMIT&I&I? WITHSCORES?", "ZRANGE K X X BYLEX REV? LIMIT&I&I?", "ZRANGEBYSCORE K B B WITHSCORES? LIMIT&I&I?", "ZREVRANGEBYSCORE K B B LIMIT&I&I? WITHSCORES?", "ZRANGEBYLEX K X X LIMIT&I&I?", "ZREVRANGEBYLEX K X X", "ZREMRANGEBYRANK K I I", "ZREMRANGEBYSCORE K B B", "ZREMRANGEBYLEX K X X", "ZUNIONSTORE K N K K*", "ZUNIONSTORE K 2 K K WEIGHTS F F AGGREGATE?&SUM|MIN|MAX|x", "ZINTERSTORE K 2 K K AGGREGATE SUM|MIN|MAX", "ZUNION N K K WITHSCORES?", "ZINTER 2 K K WEIGHTS F F WITHSCORES?", "ZDIFF N K K WITHSCORES?", "ZDIFFSTORE K N K K", "ZINTERCARD N K K LIMIT? I?", "ZPOPMIN K I?", "ZPOPMAX K I?", "ZMPOP N K K* MIN|MAX|x COUNT? I?", "ZRANGESTORE K K I I", "SADD K V V", "SET K V"},
	"stream": {"XADD K D f V", "XADD K D f V g V", "XADD K NOMKSTREAM|MAXLEN&N|MINID&D|x? D f V", "XADD K MAXLEN|MINID =|~|x? N|D D f V", "XLEN K", "XRANGE K D D COUNT? I?", "XREVRANGE K D D COUNT? I?", "XDEL K D D*", "XTRIM K MAXLEN|MINID|x =|~? N|D", "XGROUP CREATE K g D|$ MKSTREAM?", "XGROUP CREATE K h 0 ENTRIESREAD N", "XGROUP DESTROY K g|h|x", "XGROUP CREATECONSUMER K g c|e", "XGROUP DELCONSUMER K g c", "XGROUP SETID K g D", "XREADGROUP GROUP g|h c COUNT I STREAMS K >|0|D", "XREADGROUP GROUP g c NOACK? STREAMS K >", "XREAD COUNT? I? STREAMS K D", "XREAD STREAMS K K D D", "XACK K g D D*", "XACKDEL K g KEEPREF|DELREF|ACKED? IDS N D D*", "XDELEX K KEEPREF|DELREF|ACKED? IDS N D D*", "XPENDING K g", "XPENDING K g - + I", "XAUTOCLAIM K g c 0 D COUNT I JUSTID", "XCLAIM K g c 0 D D* JUSTID", "XSETID K D", "SET K V"},
}

func state(c *conn, k string) string {
	t := c.do("TYPE", k)
	ttl := c.do("TTL", k)
	if len(ttl) > 1 && ttl[1] != '-' {
		ttl = ":ttl"
	}
	v := ""
	switch t {
	case "+string":
		v = c.do("GET", k)
	case "+list":
		v = c.do("LRANGE", k, "0", "-1")
	case "+set":
		v = c.do("SMEMBERS", k)
	case "+hash":
		v = c.do("HGETALL", k)
	case "+zset":
		v = c.do("ZRANGE", k, "0", "-1", "WITHSCORES")
	case "+stream":
		v = c.do("XRANGE", k, "-", "+") + " " + c.do("XINFO", "GROUPS", k)
	}
	if len(v) > 400 {
		v = v[:400]
	}
	return t + ttl + " " + v
}

func all(c *conn, prefix string) string {
	var o []string
	for _, k := range keyNames {
		o = append(o, k+"="+state(c, prefix+k))
	}
	return strings.Join(o, "; ")
}

var num = regexp.MustCompile(`[0-9.]+|"[^"]*"`)

func sig(s string) string {
	if strings.HasPrefix(s, "-") {
		return s
	}
	s = num.ReplaceAllString(s, "#")
	if len(s) > 25 {
		s = s[:25]
	}
	return s
}

// skip commands whose result depends on time or randomness
var timed = regexp.MustCompile(`(?i)^(XINFO|XPENDING|PTTL|PEXPIRETIME|HPTTL)$`)

func worker(name string, db int, seed int64, end time.Time, real, mini string, mu *sync.Mutex, seen map[string]int, n *int) {
	r := rand.New(rand.NewSource(seed))
	a, b := dial(real), dial(mini)
	prefix := "w" + strconv.Itoa(db) + ":"
	reset := func() {
		for _, c := range []*conn{a, b} {
			args := []string{"DEL"}
			for _, k := range keyNames {
				args = append(args, prefix+k)
			}
			c.do(args...)
		}
	}
	reset()
	ts := fam[name]
	prev := all(a, prefix)
	for time.Now().Before(end) {
		cmd := gen(r, prefix, pick(r, ts))
		if timed.MatchString(cmd[0]) && name != "stream" {
			continue
		}
		if os.Getenv("TRACE") != "" && strings.EqualFold(cmd[0], os.Getenv("TRACE")) {
			fmt.Printf(">>> %q\n", cmd)
			os.Stdout.Sync()
		}
		x, y := a.do(cmd...), b.do(cmd...)
		if strings.HasPrefix(y, "IOERR") {
			// the second server went away: say what we sent it
			fmt.Printf("!!! connection lost after %q: %s\n", cmd, y)
			os.Exit(3)
		}
		sx, sy := all(a, prefix), all(b, prefix)
		if strings.HasPrefix(x, "IOERR") {
			fmt.Printf("REAL IOERR on %q: %s\n", cmd, x)
			a = dial(real)
		}
		if x != y || sx != sy {
			s := strings.ToUpper(cmd[0]) + " | " + sig(x) + " | " + sig(y)
			if x == y {
				s = strings.ToUpper(cmd[0]) + " STATE"
			}
			mu.Lock()
			if seen[s] == 0 && len(seen) < 400 {
				fmt.Printf("@@ %s\n   cmd    %q\n   before %.300s\n   redis  %.240s\n   mini   %.240s\n", s, cmd, prev, x, y)
				if sx != sy {
					fmt.Printf("   redis state %.300s\n   mini  state %.300s\n", sx, sy)
				}
			}
			seen[s]++
			mu.Unlock()
			if strings.HasPrefix(y, "IOERR") {
				b = dial(mini)
			}
			reset()
			sx = all(a, prefix)
		} else if r.Intn(50) == 0 {
			reset()
			sx = all(a, prefix)
		}
		prev = sx
		mu.Lock()
		*n++
		mu.Unlock()
	}
}

func main() {
	real, other := os.Args[1], os.Args[2]
	dur, _ := time.ParseDuration(os.Args[3])
	var (
		mu   sync.Mutex
		seen = map[string]int{}
		n    int
		wg   sync.WaitGroup
		end  = time.Now().Add(dur)
		db   = 0
	)
	var names []string
	for k := range fam {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, name := range names {
		if f := os.Getenv("ONLY"); f != "" && f != name {
			continue
		}
		for w := 0; w < 2; w++ {
			if os.Getenv("ONLY") != "" && w > 0 {
				continue
			}
			db++
			wg.Add(1)
			go func(name string, db int) {
				defer wg.Done()
				worker(name, db, int64(db)*7919+1, end, real, other, &mu, seen, &n)
			}(name, db)
		}
	}
	wg.Wait()
	var ks []string
	for k, v := range seen {
		ks = append(ks, fmt.Sprintf("%6d %s", v, k))
	}
	sort.Strings(ks)
	fmt.Println("==== summary: commands", n, "distinct differences", len(seen))
	for _, k := range ks {
		fmt.Println(k)
	}
}
