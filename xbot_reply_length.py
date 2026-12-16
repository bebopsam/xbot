"""Reply-length, signature, and abstain enforcement for public X replies.

X caps a reply at 280 **weighted** characters, not Python code points. This module
implements twitter-text v3 weighted counting deterministically (stdlib only):

* URLs charge 23 characters (X's t.co link budget). Scheme tokens (including
  malformed URL-like tokens so they are never undercounted) and bare domains
  use twitter-text-compatible domain/TLD/punycode, path, query, balanced-paren,
  and Unicode handling; weighting and stripping share the same spans.
* Text is NFC-normalized before counting. Characters in codepoint ranges
  0-4351, 8192-8205, 8208-8223, and 8242-8247 weigh 1; everything else weighs 2.
* Emoji sequences (ZWJ sequences, regional-indicator flags, keycaps, skin-tone
  modifiers, variation-selector emoji, and tag sequences) weigh 2 as one unit.
  Combining marks remain attached to a base character for trimming and weigh
  according to the ranges above; a ZWJ outside an emoji sequence is a normal
  weight-1 codepoint.
* Sentence-aware trimming never splits a URL or grapheme/emoji cluster.

Three layers use it:

* :func:`trim_to_budget` — cuts an overlong reply at the last complete sentence so
  the public reply never ends mid-word or with a dangling ellipsis.
* :func:`transform_llm_output` — the Hermes ``transform_llm_output`` hook callback.
  It only touches X turns (``platform == "x"``) and only replaces the text when it
  is actually over budget, so unrelated surfaces are untouched.
* :func:`compose_signed_reply` — reserves and appends the optional operator reply
  signature after body sanitization so URL/@handle stripping and trimming cannot
  alter or drop it.

Trimmed text is always a prefix of the original: the hook never invents content.
The optional exact sentinel ``NO_REPLY`` (see :func:`is_abstain`) is recognized by
callers before length trimming or posting.
"""
from __future__ import annotations

import logging
import os
import re
import unicodedata

log = logging.getLogger("plugins.platforms.xbot")

MAX_LEN = 280
COMFORT_LEN = 240
PLATFORM_KEY = "x"
ABSTAIN_SENTINEL = "NO_REPLY"
SIGNATURE_ENV = "XBOT_REPLY_SIGNATURE"
MAX_SIGNATURE_LEN = 60
MAX_SIGNATURE_RAW_LEN = 120
MAX_REPLY_RAW_CHARS = 1000
URL_WEIGHT = 23

# A sentence ends with . ! ? or an ellipsis, optionally followed by a closing quote.
_SENTENCE_END_RE = re.compile(r"[.!?…][\"'’”\)\]]*")
_WHITESPACE_RE = re.compile(r"[ \t]+")

# Scheme/www tokens include malformed URL-like forms (for example ``https://`` or
# ``www.`` with no host) so weighted counting stays conservative.
_SCHEME_START_RE = re.compile(r"(?i)(?<![A-Za-z0-9@＠$#＃])https?://")
_MALFORMED_SCHEME_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9@＠$#＃])(?:https?:/+|www\.)"
)
_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9_])@[A-Za-z0-9_]{1,15}")

# Twitter-text v3 valid generic and country-code TLDs (ASCII and IDN forms)
# plus explicit common file-extension exceptions. Unlike a permissive suffix
# regex, this accepts real ccTLDs such as .sh/.py/.md/.rs/.so and punycode
# .xn--* while rejecting ordinary filenames and unknown suffixes such as .zz.
_VALID_TLDS = frozenset(
    """
aaa aarp abarth abb abbott abbvie abc able abogado abudhabi ac academy
accenture accountant accountants aco active actor ad adac ads adult ae aeg
aero aetna af afamilycompany afl africa ag agakhan agency ai aig aigo
airbus airforce airtel akdn al alfaromeo alibaba alipay allfinanz allstate ally alsace
alstom am americanexpress americanfamily amex amfam amica amsterdam an analytics android anquan
anz ao aol apartments app apple aq aquarelle ar arab aramco archi
army arpa art arte as asda asia associates at athleta attorney au
auction audi audible audio auspost author auto autos avianca aw aws ax
axa az azure ba baby baidu banamex bananarepublic band bank bar barcelona
barclaycard barclays barefoot bargains baseball basketball bauhaus bayern bb bbc bbt bbva
bcg bcn bd be beats beauty beer bentley berlin best bestbuy bet
bf bg bh bharti bi bible bid bike bing bingo bio biz
bj bl black blackfriday blanco blockbuster blog bloomberg blue bm bms bmw
bn bnl bnpparibas bo boats boehringer bofa bom bond boo book booking
boots bosch bostik boston bot boutique box bq br bradesco bridgestone broadway
broker brother brussels bs bt budapest bugatti build builders business buy buzz
bv bw by bz bzh ca cab cafe cal call calvinklein cam
camera camp cancerresearch canon capetown capital capitalone car caravan cards care career
careers cars cartier casa case caseih cash casino cat catering catholic cba
cbn cbre cbs cc cd ceb center ceo cern cf cfa cfd
cg ch chanel channel charity chase chat cheap chintai chloe christmas chrome
chrysler church ci cipriani circle cisco citadel citi citic city cityeats ck
cl claims cleaning click clinic clinique clothing cloud club clubmed cm cn
co coach codes coffee college cologne com comcast commbank community company compare
computer comsec condos construction consulting contact contractors cooking cookingchannel cool coop corsica
country coupon coupons courses cpa cr credit creditcard creditunion cricket crown crs
cruise cruises csc cu cuisinella cv cw cx cy cymru cyou cz
dabur dad dance data date dating datsun day dclk dds de deal
dealer deals degree delivery dell deloitte delta democrat dental dentist desi design
dev dhl diamonds diet digital direct directory discount discover dish diy dj
dk dm dnp do docs doctor dodge dog doha domains doosan dot
download drive dtv dubai duck dunlop duns dupont durban dvag dvr dz
earth eat ec eco edeka edu education ee eg eh email emerck
energy engineer engineering enterprises epost epson equipment er ericsson erni es esq
estate esurance et etisalat eu eurovision eus events everbank exchange expert exposed
express extraspace fage fail fairwinds faith family fan fans farm farmers fashion
fast fedex feedback ferrari ferrero fi fiat fidelity fido film final finance
financial fire firestone firmdale fish fishing fit fitness fj fk flickr flights
flir florist flowers flsmidth fly fm fo foo food foodnetwork football ford
forex forsale forum foundation fox fr free fresenius frl frogans frontdoor frontier
ftr fujitsu fujixerox fun fund furniture futbol fyi ga gal gallery gallo
gallup game games gap garden gay gb gbiz gd gdn ge gea
gent genting george gf gg ggee gh gi gift gifts gives giving
gl glade glass gle global globo gm gmail gmbh gmo gmx gn
godaddy gold goldpoint golf goo goodhands goodyear goog google gop got gov
gp gq gr grainger graphics gratis green gripe grocery group gs gt
gu guardian gucci guge guide guitars guru gw gy hair hamburg hangout
haus hbo hdfc hdfcbank health healthcare help helsinki here hermes hgtv hiphop
hisamitsu hitachi hiv hk hkt hm hn hockey holdings holiday homedepot homegoods
homes homesense honda honeywell horse hospital host hosting hot hoteles hotels hotmail
house how hr hsbc ht htc hu hughes hyatt hyundai ibm icbc
ice icu id ie ieee ifm iinet ikano il im imamat imdb
immo immobilien in inc industries infiniti info ing ink institute insurance insure
int intel international intuit investments io ipiranga iq ir irish is iselect
ismaili ist istanbul it itau itv iveco iwc jaguar java jcb jcp
je jeep jetzt jewelry jio jlc jll jm jmp jnj jo jobs
joburg jot joy jp jpmorgan jprs juegos juniper kaufen kddi ke kerryhotels
kerrylogistics kerryproperties kfh kg kh ki kia kim kinder kindle kitchen kiwi
km kn koeln komatsu kosher kp kpmg kpn kr krd kred kuokgroup
kw ky kyoto kz la lacaixa ladbrokes lamborghini lamer lancaster lancia lancome
land landrover lanxess lasalle lat latino latrobe law lawyer lb lc lds
lease leclerc lefrak legal lego lexus lgbt li liaison lidl life lifeinsurance
lifestyle lighting like lilly limited limo lincoln linde link lipsy live living
lixil lk llc llp loan loans locker locus loft lol london lotte
lotto love lpl lplfinancial lr ls lt ltd ltda lu lundbeck lupin
luxe luxury lv ly ma macys madrid maif maison makeup man management
mango map market marketing markets marriott marshalls maserati mattel mba mc mcd
mcdonalds mckinsey md me med media meet melbourne meme memorial men menu
meo merckmsd metlife mf mg mh miami microsoft mil mini mint mit
mitsubishi mk ml mlb mls mm mma mn mo mobi mobile mobily
moda moe moi mom monash money monster montblanc mopar mormon mortgage moscow
moto motorcycles mov movie movistar mp mq mr ms msd mt mtn
mtpc mtr mu museum mutual mutuelle mv mw mx my mz na
nab nadex nagoya name nationwide natura navy nba nc ne nec net
netbank netflix network neustar new newholland news next nextdirect nexus nf nfl
ng ngo nhk ni nico nike nikon ninja nissan nissay nl no
nokia northwesternmutual norton now nowruz nowtv np nr nra nrw ntt nu
nyc nz obi observer off office okinawa olayan olayangroup oldnavy ollo om
omega one ong onion onl online onyourside ooo open oracle orange org
organic orientexpress origins osaka otsuka ott ovh pa page pamperedchef panasonic panerai
paris pars partners parts party passagens pay pccw pe pet pf pfizer
pg ph pharmacy phd philips phone photo photography photos physio piaget pics
pictet pictures pid pin ping pink pioneer pizza pk pl place play
playstation plumbing plus pm pn pnc pohl poker politie porn post pr
pramerica praxi press prime pro prod productions prof progressive promo properties property
protection pru prudential ps pt pub pw pwc py qa qpon quebec
quest qvc racing radio raid re read realestate realtor realty recipes red
redstone redumbrella rehab reise reisen reit reliance ren rent rentals repair report
republican rest restaurant review reviews rexroth rich richardli ricoh rightathome ril rio
rip rmit ro rocher rocks rodeo rogers room rs rsvp ru rugby
ruhr run rw rwe ryukyu sa saarland safe safety sakura sale salon
samsclub samsung sandvik sandvikcoromant sanofi sap sapo sarl sas save saxo sb
sbi sbs sc sca scb schaeffler schmidt scholarships school schule schwarz science
scjohnson scor scot sd se search seat secure security seek select sener
services ses seven sew sex sexy sfr sg sh shangrila sharp shaw
shell shia shiksha shoes shop shopping shouji show showtime shriram si silk
sina singles site sj sk ski skin sky skype sl sling sm
smart smile sn sncf so soccer social softbank software sohu solar solutions
song sony soy space spiegel sport spot spreadbetting sr srl srt ss
st stada staples star starhub statebank statefarm statoil stc stcgroup stockholm storage
store stream studio study style su sucks supplies supply support surf surgery
suzuki sv swatch swiftcover swiss sx sy sydney symantec systems sz tab
taipei talk taobao target tatamotors tatar tattoo tax taxi tc tci td
tdk team tech technology tel telecity telefonica temasek tennis teva tf tg
th thd theater theatre tiaa tickets tienda tiffany tips tires tirol tj
tjmaxx tjx tk tkmaxx tl tm tmall tn to today tokyo tools
top toray toshiba total tours town toyota toys tp tr trade trading
training travel travelchannel travelers travelersinsurance trust trv tt tube tui tunes tushu
tv tvs tw tz ua ubank ubs uconnect ug uk um unicom
university uno uol ups us uy uz va vacations vana vanguard vc
ve vegas ventures verisign vermögensberater vermögensberatung versicherung vet vg vi viajes video
vig viking villas vin vip virgin visa vision vista vistaprint viva vivo
vlaanderen vn vodka volkswagen volvo vote voting voto voyage vu vuelos wales
walmart walter wang wanggou warman watch watches weather weatherchannel webcam weber website
wed wedding weibo weir wf whoswho wien wiki williamhill win windows wine
winners wme wolterskluwer woodside work works world wow ws wtc wtf xbox
xerox xfinity xihuan xin xperia xxx xyz yachts yahoo yamaxun yandex ye
yodobashi yoga yokohama you youtube yt yun za zappos zara zero zip
zippo zm zone zuerich zw ελ ευ бг бел дети ею католик
ком мкд мон москва онлайн орг рус рф сайт срб укр қаз
հայ קום ابوظبي اتصالات ارامكو الاردن البحرين الجزائر السعودية العليان المغرب امارات
ایران بارت بازار بيتك بھارت تونس سودان سورية شبكة عراق عرب عمان
فلسطين قطر كاثوليك كوم مصر مليسيا موبايلي موريتانيا موقع همراه پاکستان ڀارت
कॉम नेट भारत भारतम् भारोत संगठन বাংলা ভারত ভাৰত ਭਾਰਤ ભારત ଭାରତ
இந்தியா இலங்கை சிங்கப்பூர் భారత్ ಭಾರತ ഭാരതം ලංකා คอม ไทย ລາວ გე みんな
クラウド グーグル コム ストア セール ファッション ポイント 世界 中信 中国 中國 中文网
企业 佛山 信息 健康 八卦 公司 公益 台湾 台灣 商城 商店 商标
嘉里 嘉里大酒店 在线 大众汽车 大拿 天主教 娱乐 家電 工行 广东 微博 慈善
我爱你 手机 手表 招聘 政务 政府 新加坡 新闻 时尚 書籍 机构 淡马锡
游戏 澳門 点看 珠宝 移动 组织机构 网址 网店 网站 网络 联通 诺基亚
谷歌 购物 通販 集团 電訊盈科 飞利浦 食品 餐厅 香格里拉 香港 닷넷 닷컴
삼성 한국
    """.split()
)
_FILE_EXTENSION_EXCEPTIONS = frozenset(
    (
        "txt json js ts tsx jsx css html htm xml yaml yml toml cfg conf ini log "
        "webp rb lua ipynb php rtf png jpg jpeg gif svg pdf doc docx xls xlsx "
        "ppt pptx csv sql bash zsh lock env bak tmp dat db sqlite class cpp hpp "
        "c h o dll exe bin wasm zip java tar gz tgz go"
    ).split()
)
_LATIN_ACCENTS = (
    "\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u00ff"
    "\u0100-\u024f\u0253\u0254\u0256\u0257\u0259\u025b\u0263\u0268"
    "\u026f\u0272\u0289\u028b\u02bb\u0300-\u036f\u1e00-\u1eff"
)
_DOMAIN_CHAR_RE = re.compile(rf"[A-Za-z0-9{_LATIN_ACCENTS}]")
_BARE_START_RE = re.compile(
    rf"(?<![A-Za-z0-9@＠$#＃/._\-{_LATIN_ACCENTS}])[A-Za-z0-9{_LATIN_ACCENTS}]"
)
_PUNYCODE_RE = re.compile(r"xn--[a-z0-9-]{2,59}")
_PUNCTUATION_CHARS = frozenset("- _!\"#$%&'()*+,./:;<=>?@[\\]^`{|}~".replace(" ", ""))
_URL_PATH_GENERAL_CHARS = frozenset("!*';:=+,.$/%#[]\u2013_~|&@-")
_URL_PATH_ENDING_CHARS = frozenset("+-_=#/")
_URL_QUERY_CHARS = frozenset("!?*'@();:&=+$/%#[]-_.,~|")
_URL_QUERY_ENDING_CHARS = frozenset("-_&=#/")
_FALLBACK_URL_CHARS = frozenset("-._~:/?#[]@!$&'()*+,;=%")

_ZWJ = "\u200d"
_VARIATION_SELECTORS = frozenset({"\ufe0e", "\ufe0f"})
_BIDI_CONTROLS = frozenset(
    "\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202e"
    "\u2066\u2067\u2068\u2069"
)
_EMOJI_RANGES = (
    (0x00A9, 0x00A9),
    (0x00AE, 0x00AE),
    (0x1F000, 0x1FAFF),
    (0x1F1E6, 0x1F1FF),
    (0x203C, 0x203C),
    (0x2049, 0x2049),
    (0x2122, 0x2122),
    (0x2139, 0x2139),
    (0x2194, 0x21AA),
    (0x2300, 0x23FF),
    (0x24C2, 0x24C2),
    (0x25AA, 0x25AC),
    (0x25B6, 0x25B6),
    (0x25C0, 0x25C0),
    (0x25FB, 0x25FE),
    (0x2600, 0x27BF),
    (0x2934, 0x2935),
    (0x2B00, 0x2BFF),
    (0x3030, 0x3030),
    (0x303D, 0x303D),
    (0x3297, 0x3297),
    (0x3299, 0x3299),
)
# Bases that collapse with VS16 (\uFE0F) into one emoji sequence per twemoji.
# Encoded as hex deltas from the previous codepoint; VS15 (\uFE0E) never collapses.
_VS16_EMOJI_BASE_DELTAS = (
    "a9 5 1f8e d d9 17 5b 1 1 1 1 1 10 1 170 1 d a7 1e 1 1 2 1 6 1 1 c8 e8 1 b a "
    "3b 1 1 1 2 1 1 1 1 a 3 3 1 3 5 3 2 1 3 4 4 1 9 1 1 6 2 6 1 1 1 1 1 1 1 1 1 "
    "1 1 c 1 3 2 1 2 13 4 13 1 1 1 1 1 2 2 1 4 1 9 1 5 1 c 1 6 1 3 7 2 2 1 15 1 "
    "6 1 1 1 1 1 2 1 1 1 3 5 6 1 3 1 2 3 2 2 7 4 12 1 10 3 10 c 1 3d 193 1 1d0 1 "
    "1 14 1 34 5 4db d 25a 2 1bd6b 16c 1 d 1 83 18 15 8 ea 3 1 1 1 1 1 1 1 1 a "
    "47 19 1 2 1 1 3 1 2c 1 1 1 6 1 1 1 1 1 1 1 1 1 1 1 14 2 2 48 2 bc 4c 1 25 1 "
    "3 1 1 1 1 1 1 e 3 1 1 1 3 15 3 9 1 a 6 1 1 d 1 1 9 1 1 3 2 5 7 4 7 d1 2 1 1 "
    "11 1 1 1 1 1 4 7 3"
)


def _decode_vs16_bases():
    bases = set()
    codepoint = 0
    for delta in _VS16_EMOJI_BASE_DELTAS.split():
        codepoint += int(delta, 16)
        bases.add(codepoint)
    return frozenset(bases)


_VS16_EMOJI_BASES = _decode_vs16_bases()

# Shared secret-like token/key screening used by approval prompts, operator
# replies, and reply-signature validation.
SECRET_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])"
    r"(?P<key>access[_-]?token|refresh[_-]?token|client[_-]?secret|api[_-]?key|"
    r"apikey|token|secret|password|passwd|authorization|cookie|xai[_-]?key)"
    r"(?![A-Za-z0-9])"
    r"(?P<sep>[\"']?\s*[:=]\s*|\s+)"
    r"(?:(?:bearer|basic|digest)\s+)?"
    r"(?P<val>\"[^\"]*\"|'[^']*'|[^\s,;]+)"
)
SCHEME_SECRET_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])"
    r"(?P<scheme>bearer|basic|digest)"
    r"(?P<sep>\s*[:=]\s*|\s+)"
    r"(?P<val>\S+)"
)
STRICT_SCHEME_SECRET_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])(?:bearer|basic|digest)"
    r"(?:\s*[:=]\s*|\s+)\S+"
)
KEYLIKE_RE = re.compile(
    r"(?<![A-Za-z0-9])"
    r"(?:(?:xai|sk|ghp|gho|ghs|github_pat|hf|glpat|npm|xox[baprs])[-_][A-Za-z0-9._-]{8,}"
    r"|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{20,}|eyJ[A-Za-z0-9._-]{8,})"
    r"(?![A-Za-z0-9])"
)
PEM_KEY_RE = re.compile(r"-----BEGIN(?: [A-Z0-9]+)*-----|-----BEGIN")
SECRET_ASSIGN_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])"
    r"(?:access[_-]?token|refresh[_-]?token|client[_-]?secret|api[_-]?key|"
    r"apikey|authorization|password|passwd|secret|token|cookie|xai[_-]?key)"
    r"[\"']?\s*[:=]\s*\S+"
)
LONG_TOKEN_RE = re.compile(r"[A-Za-z0-9_\-]{40,}")


def reply_body_budget(
    max_len: int = MAX_LEN, signature=None, profile_home=None
) -> int:
    """Weighted body budget after reserving an appended signature and separator."""
    resolved = (
        reply_signature(profile_home=profile_home)
        if signature is None
        else validate_reply_signature(signature)
    )
    if not resolved:
        return max_len
    reserve = weighted_length(resolved) + weighted_length(" ")
    return max(0, max_len - reserve)


def reply_length_rule(
    max_len: int = MAX_LEN,
    comfort_len: int = COMFORT_LEN,
    signature=None,
    profile_home=None,
) -> str:
    """The prompt rule that states the exact weighted character budget.

    When an appended signature is configured, the stated body budget reserves its
    weighted length plus the separating space so the composed reply fits.
    """
    resolved = (
        reply_signature(profile_home=profile_home)
        if signature is None
        else validate_reply_signature(signature)
    )
    if not resolved:
        return (
            f"X reply length rule: you have a hard budget of exactly {max_len} characters total — "
            "count every letter, space, punctuation mark, emoji, and @handle "
            "(X weighted counting: links count as 23, CJK/Korean/Japanese and emoji count as 2, "
            "other characters as 1). "
            f"Aim for 200-{comfort_len} characters, count your exact final text before sending, "
            "and finish the final sentence cleanly with punctuation. The reply is threaded "
            "automatically, so an @handle is not needed. Never exceed the budget; overlong drafts "
            "are cut and lose their ending. If you have nothing useful to add, reply with exactly "
            f"{ABSTAIN_SENTINEL} and nothing else to withhold the reply."
        )
    signature_weight = weighted_length(resolved)
    body_max = reply_body_budget(max_len=max_len, signature=resolved)
    comfort = min(comfort_len, body_max)
    return (
        f"X reply length rule: you have a hard budget of exactly {max_len} characters total — "
        f"an operator signature ({signature_weight} weighted characters plus a separating space) "
        f"is appended automatically, so your reply body must be at most {body_max} weighted characters. "
        "Count every letter, space, punctuation mark, emoji, and @handle "
        "(X weighted counting: links count as 23, CJK/Korean/Japanese and emoji count as 2, "
        "other characters as 1). "
        f"Aim for 200-{comfort} characters, count your exact final text before sending, "
        "and finish the final sentence cleanly with punctuation. The reply is threaded "
        "automatically, so an @handle is not needed. Never exceed the budget; overlong drafts "
        "are cut and lose their ending. If you have nothing useful to add, reply with exactly "
        f"{ABSTAIN_SENTINEL} and nothing else to withhold the reply."
    )


def _is_regional_indicator(char: str) -> bool:
    return 0x1F1E6 <= ord(char) <= 0x1F1FF


def _is_extender(char: str) -> bool:
    cp = ord(char)
    if char in _VARIATION_SELECTORS:
        return True
    if 0x1F3FB <= cp <= 0x1F3FF:  # skin-tone modifiers
        return True
    if 0xE0020 <= cp <= 0xE007F:  # tag characters used by subdivision flags
        return True
    try:
        category = unicodedata.category(char)
    except Exception:
        category = ""
    return category in ("Mn", "Me", "Mc")


def _is_emoji_codepoint(cp: int) -> bool:
    for start, end in _EMOJI_RANGES:
        if start <= cp <= end:
            return True
    return False


def _codepoint_weight(cp: int) -> int:
    if (
        cp <= 4351
        or 8192 <= cp <= 8205
        or 8208 <= cp <= 8223
        or 8242 <= cp <= 8247
    ):
        return 1
    return 2


def _emoji_sequence_end(text: str, start: int):
    """Return the end of a multi-codepoint emoji sequence at ``start`` or None."""
    n = len(text)
    char = text[start]
    cp = ord(char)
    if _is_regional_indicator(char):
        if start + 1 < n and _is_regional_indicator(text[start + 1]):
            return start + 2
        return None
    if char in "0123456789#*":
        index = start + 1
        if index < n and text[index] == "\ufe0f":
            index += 1
        if index < n and text[index] == "\u20e3":
            return index + 1
        return None
    if not _is_emoji_codepoint(cp):
        return None
    index = start + 1
    special = False
    if index < n and text[index] == "\ufe0f" and cp in _VS16_EMOJI_BASES:
        index += 1
        special = True
    elif index < n and text[index] in _VARIATION_SELECTORS:
        return None
    while index < n and 0x1F3FB <= ord(text[index]) <= 0x1F3FF:
        index += 1
        special = True
    if cp == 0x1F3F4:
        tag_index = index
        tag_count = 0
        while tag_index < n and 0xE0020 <= ord(text[tag_index]) <= 0xE007E:
            tag_index += 1
            tag_count += 1
        if tag_count:
            if tag_index < n and text[tag_index] == "\U000E007F":
                index = tag_index + 1
                special = True
            else:
                return None
    while (
        index + 1 < n
        and text[index] == _ZWJ
        and _is_emoji_codepoint(ord(text[index + 1]))
    ):
        index += 2
        while index < n and (
            text[index] == "\ufe0f"
            or 0x1F3FB <= ord(text[index]) <= 0x1F3FF
        ):
            index += 1
        special = True
    return index if special else None


def _cluster_weight(cluster: str) -> int:
    if not cluster:
        return 0
    if _emoji_sequence_end(cluster, 0) == len(cluster):
        return 2
    normalized = unicodedata.normalize("NFC", cluster)
    return sum(_codepoint_weight(ord(char)) for char in normalized)


def _next_cluster_end(text: str, start: int) -> int:
    sequence_end = _emoji_sequence_end(text, start)
    if sequence_end is not None:
        return sequence_end
    n = len(text)
    index = start + 1
    while index < n and text[index] != _ZWJ and _is_extender(text[index]):
        index += 1
    return index


def _is_latin_domain_char(char: str) -> bool:
    return bool(_DOMAIN_CHAR_RE.fullmatch(char))


def _valid_tld(tld: str) -> bool:
    tld = (tld or "").lower()
    if not tld or tld in _FILE_EXTENSION_EXCEPTIONS:
        return False
    if tld in _VALID_TLDS:
        return True
    if not _PUNYCODE_RE.fullmatch(tld):
        return False
    try:
        decoded = tld.encode("ascii").decode("idna").lower()
    except (UnicodeError, ValueError):
        return False
    return bool(decoded) and decoded != tld and decoded in _VALID_TLDS


_UNICODE_TLDS = tuple(
    sorted((tld for tld in _VALID_TLDS if not tld.isascii()), key=len, reverse=True)
)


def _invalid_tld_boundary(char: str) -> bool:
    return char.isascii() and (char.isalnum() or char in "@+-")


def _match_unicode_tld(text: str, start: int):
    for tld in _UNICODE_TLDS:
        if text.startswith(tld, start):
            return start + len(tld)
        if len(text) - start >= len(tld) and (
            text[start : start + len(tld)].lower() == tld
        ):
            return start + len(tld)
    return None


def _scan_latin_domain(text: str, start: int):
    n = len(text)
    index = start
    label_count = 0
    best_end = None
    while True:
        segment_start = index
        while index < n and (
            _is_latin_domain_char(text[index]) or text[index] == "-"
        ):
            index += 1
        if index == segment_start:
            break
        label = text[segment_start:index]
        if label.startswith("-") or label.endswith("-"):
            break
        label_count += 1
        if label_count >= 2 and _valid_tld(label):
            if index == n or not _invalid_tld_boundary(text[index]):
                best_end = index
        if index < n and text[index] == ".":
            next_pos = index + 1
            if next_pos < n and _is_latin_domain_char(text[next_pos]):
                index = next_pos
                continue
            unicode_end = _match_unicode_tld(text, next_pos) if next_pos < n else None
            if unicode_end is not None and (
                unicode_end == n
                or not _invalid_tld_boundary(text[unicode_end])
            ):
                best_end = unicode_end
            break
        break
    return best_end


def _is_unicode_domain_char(char: str) -> bool:
    if char in _PUNCTUATION_CHARS or char.isspace():
        return False
    cp = ord(char)
    if 0x2000 <= cp <= 0x206F:
        return False
    if _is_emoji_codepoint(cp) and cp >= 0x1F000:
        return False
    try:
        category = unicodedata.category(char)
    except Exception:
        category = ""
    return category[0] not in ("Z", "C")


def _scan_unicode_domain(text: str, start: int):
    """Twitter-text-like Unicode domain fallback (mostly for scheme URLs)."""
    n = len(text)
    index = start
    labels = []
    label_starts = []
    best_end = None
    while True:
        segment_start = index
        while index < n and (
            _is_unicode_domain_char(text[index]) or text[index] == "-"
        ):
            index += 1
        if index == segment_start:
            break
        label = text[segment_start:index]
        if label.startswith("-") or label.endswith("-"):
            break
        labels.append(label)
        label_starts.append(segment_start)
        if len(labels) >= 2:
            if _valid_tld(label) and (
                index == n or not _invalid_tld_boundary(text[index])
            ):
                best_end = index
            elif not _valid_tld(label):
                for cut in range(len(label) - 1, 1, -1):
                    if not _valid_tld(label[:cut]):
                        continue
                    candidate_end = segment_start + cut
                    if (
                        candidate_end == n
                        or not _invalid_tld_boundary(text[candidate_end])
                    ):
                        best_end = candidate_end
                        break
        if index < n and text[index] == ".":
            if index + 1 < n and _is_unicode_domain_char(text[index + 1]):
                index += 1
                continue
            break
        break
    return best_end


def _is_general_path_char(char: str) -> bool:
    if _is_latin_domain_char(char):
        return True
    cp = ord(char)
    return 0x0400 <= cp <= 0x04FF or char in _URL_PATH_GENERAL_CHARS


def _is_path_ending_char(char: str) -> bool:
    if _is_latin_domain_char(char):
        return True
    cp = ord(char)
    return 0x0400 <= cp <= 0x04FF or char in _URL_PATH_ENDING_CHARS


def _is_query_char(char: str) -> bool:
    return (char.isascii() and char.isalnum()) or char in _URL_QUERY_CHARS


def _is_query_ending_char(char: str) -> bool:
    return (char.isascii() and char.isalnum()) or char in _URL_QUERY_ENDING_CHARS


def _scan_balanced_paren(text: str, start: int, depth: int = 0):
    n = len(text)
    if depth >= 2 or start >= n or text[start] != "(":
        return None
    index = start + 1
    content = False
    while index < n:
        char = text[index]
        if char == ")":
            return index + 1 if content else None
        if char == "(":
            if depth + 1 >= 2:
                return None
            end = _scan_balanced_paren(text, index, depth + 1)
            if end is None:
                return None
            index = end
            content = True
            continue
        if _is_general_path_char(char):
            index += 1
            content = True
            continue
        return None
    return None


def _scan_path(text: str, slash_index: int) -> int:
    n = len(text)
    index = slash_index + 1
    last_good = index
    while index < n:
        char = text[index]
        if char == "(":
            end = _scan_balanced_paren(text, index, 0)
            if end is None:
                break
            index = end
            last_good = end
            continue
        if _is_general_path_char(char):
            index += 1
            if _is_path_ending_char(char):
                last_good = index
            continue
        break
    return last_good


def _scan_query(text: str, question_index: int):
    n = len(text)
    index = question_index + 1
    last_good = None
    while index < n and _is_query_char(text[index]):
        if _is_query_ending_char(text[index]):
            last_good = index + 1
        index += 1
    return last_good


def _scan_url_suffix(
    text: str, index: int, *, scheme_url: bool
) -> int:
    n = len(text)
    pos = index
    if pos < n and text[pos] == ":":
        end = pos + 1
        while end < n and text[end].isascii() and text[end].isdigit():
            end += 1
        if end > pos + 1 and (
            scheme_url or (end < n and text[end] == "/")
        ):
            pos = end
    path_seen = False
    if pos < n and text[pos] == "/":
        path_seen = True
        pos = _scan_path(text, pos)
    if pos < n and text[pos] == "?" and (scheme_url or path_seen):
        query_end = _scan_query(text, pos)
        if query_end is not None:
            pos = query_end
    return pos


def _overlaps(spans, start: int, end: int) -> bool:
    return any(start < other_end and end > other_start for other_start, other_end in spans)


def _is_fallback_url_char(char: str) -> bool:
    if not isinstance(char, str) or not char:
        return False
    if char.isascii():
        if char.isspace() or char in "<>\"'`":
            return False
        return char.isalnum() or char in _FALLBACK_URL_CHARS
    try:
        category = unicodedata.category(char)
    except Exception:
        category = ""
    if char.isspace() or category in ("Cc", "Cf", "Cs", "Zl", "Zp"):
        return False
    cp = ord(char)
    if _is_emoji_codepoint(cp) and cp >= 0x1F000:
        return False
    if 0x00C0 <= cp <= 0x024F:
        return True
    if _is_general_path_char(char):
        return True
    if category and category[0] in ("L", "N", "M"):
        return _is_unicode_domain_char(char)
    return False


def _trim_fallback_url_end(text: str, start: int, end: int) -> int:
    """Drop sentence punctuation or unbalanced closers from a fallback span."""
    while end > start:
        char = text[end - 1]
        if char in ".,!?;:'\"":
            end -= 1
            continue
        if char in ")]}":
            opener = {")": "(", "]": "[", "}": "{"}[char]
            segment = text[start:end]
            if segment.count(char) > segment.count(opener):
                end -= 1
                continue
        break
    return end


def _scan_fallback_url(text: str, start: int) -> int:
    end = start
    depth = 0
    while end < len(text) and _is_fallback_url_char(text[end]):
        char = text[end]
        if char == "(":
            depth += 1
        elif char == ")":
            if depth == 0:
                break
            depth -= 1
        end += 1
    return _trim_fallback_url_end(text, start, end)


def _url_spans(text: str) -> list[tuple[int, int]]:
    """Shared twitter-text-compatible URL/bare-domain spans.

    Once a scheme or ``www.`` token matches, it always produces a URL span
    (conservatively 23 weighted characters and stripped unless URLs are allowed),
    even for userinfo/invalid-boundary hosts such as ``https://a.com@b.com``.
    """
    spans: list[tuple[int, int]] = []
    for match in _SCHEME_START_RE.finditer(text):
        start = match.start()
        host_start = match.end()
        if _overlaps(spans, start, host_start):
            continue
        host_end = _scan_latin_domain(text, host_start)
        if host_end is None:
            host_end = _scan_unicode_domain(text, host_start)
        if host_end is None:
            end = _scan_fallback_url(text, host_start)
            spans.append((start, max(end, host_start)))
            continue
        end = _scan_url_suffix(text, host_end, scheme_url=True)
        if end < len(text) and (
            text[end] == "@"
            or text[end] in "+-"
            or (text[end].isascii() and text[end].isalnum())
        ):
            end = _scan_fallback_url(text, host_start)
            spans.append((start, max(end, host_start)))
            continue
        spans.append((start, end))
    for match in _BARE_START_RE.finditer(text):
        start = match.start()
        host_end = _scan_latin_domain(text, start)
        if host_end is None:
            continue
        if _overlaps(spans, start, host_end):
            continue
        end = _scan_url_suffix(text, host_end, scheme_url=False)
        spans.append((start, end))
    for match in _MALFORMED_SCHEME_RE.finditer(text):
        start, prefix_end = match.span()
        if _overlaps(spans, start, prefix_end):
            continue
        end = _scan_fallback_url(text, prefix_end)
        end = max(end, prefix_end)
        spans.append((start, end))
    spans.sort()
    return spans


def has_url(text) -> bool:
    """True when ``text`` contains a scheme/www token or conservative bare domain."""
    if not isinstance(text, str) or not text:
        return False
    return bool(_url_spans(text))


def strip_urls(text) -> str:
    """Remove scheme/www tokens and conservative bare domains from ``text``."""
    if not isinstance(text, str) or not text:
        return "" if text is None else str(text)
    spans = _url_spans(text)
    if not spans:
        return text
    out = []
    cursor = 0
    for start, end in spans:
        if start < cursor:
            continue
        out.append(text[cursor:start])
        cursor = end
    out.append(text[cursor:])
    return "".join(out)


def _unit_list(text: str):
    """Return ``(start, end, weight, is_url)`` units; URLs stay atomic."""
    units = []
    index = 0
    n = len(text)
    for url_start, url_end in _url_spans(text):
        if url_start < index:
            continue
        while index < url_start:
            end = _next_cluster_end(text, index)
            units.append((index, end, _cluster_weight(text[index:end]), False))
            index = end
        units.append((url_start, url_end, URL_WEIGHT, True))
        index = url_end
    while index < n:
        end = _next_cluster_end(text, index)
        units.append((index, end, _cluster_weight(text[index:end]), False))
        index = end
    return units


def _iter_weighted_units(text: str):
    """Yield ``(start, end, weight)`` for URL and grapheme-cluster units."""
    for start, end, weight, _is_url in _unit_list(text):
        yield start, end, weight


def weighted_length(text: str) -> int:
    """Return the twitter-text v3 weighted character length of ``text``."""
    if not isinstance(text, str) or not text:
        return 0
    normalized = unicodedata.normalize("NFC", text)
    return sum(
        weight for _start, _end, weight, _is_url in _unit_list(normalized)
    )


def weighted_prefix(text: str, max_len: int) -> str:
    """Return the longest prefix of ``text`` whose own weighted length fits.

    Every candidate cut is re-measured on the sliced candidate itself: slicing can
    turn a previously non-URL suffix into a valid URL (or otherwise re-tokenize),
    so measuring units on the original string alone is not prefix-stable.
    """
    if not isinstance(text, str) or not text or max_len <= 0:
        return ""
    if weighted_length(text) <= max_len:
        return text
    end = 0
    for _start, unit_end, _weight, _is_url in _unit_list(text):
        if weighted_length(text[:unit_end]) <= max_len:
            end = unit_end
    return text[:end]


def fit_prefix(candidate: str, max_len: int) -> str:
    """Shrink ``candidate`` until its own weighted length fits ``max_len``."""
    if not isinstance(candidate, str) or not candidate or max_len <= 0:
        return ""
    candidate = candidate.rstrip()
    while candidate:
        if weighted_length(candidate) <= max_len:
            return candidate
        shrunk = weighted_prefix(candidate, max_len).rstrip()
        if not shrunk or shrunk == candidate:
            return ""
        candidate = shrunk
    return ""


def unit_boundaries(text: str) -> set[int]:
    boundaries = {0}
    if isinstance(text, str) and text:
        for _start, end, _weight, _is_url in _unit_list(text):
            boundaries.add(end)
    return boundaries


def strip_trailing_chars(text: str, chars: str) -> str:
    """Strip trailing single-character units without touching a URL/cluster."""
    if not text:
        return text
    units = _unit_list(text)
    end = len(text)
    while units:
        start, unit_end, weight, is_url = units[-1]
        if unit_end != end:
            break
        if is_url or weight != 1 or unit_end - start != 1 or text[start] not in chars:
            break
        end = start
        units.pop()
    return text[:end]


def sentence_end_before(text: str, limit: int | None = None) -> int:
    """Last sentence-ending index at a unit boundary outside any URL span."""
    if not isinstance(text, str) or not text:
        return -1
    limit = len(text) if limit is None else min(len(text), max(0, limit))
    boundaries = unit_boundaries(text)
    url_spans = _url_spans(text)

    def _inside_url(start: int, end: int) -> bool:
        return any(start < span_end and end > span_start for span_start, span_end in url_spans)

    best = -1
    for match in _SENTENCE_END_RE.finditer(text, 0, limit):
        if match.end() not in boundaries:
            continue
        if _inside_url(match.start(), match.end()):
            continue
        best = match.end()
    return best


def trim_to_budget(text: str, max_len: int = MAX_LEN) -> str:
    """Return ``text`` trimmed to weighted ``max_len`` at a complete sentence where possible.

    Preference order: the last complete sentence inside the budget, then the last
    word boundary, then a hard cut. A trimmed reply never ends with an ellipsis
    unless the original text did. Cutting never splits a combining sequence, ZWJ
    emoji cluster, or URL span.
    """
    if not text:
        return text
    if weighted_length(text) <= max_len:
        return text

    window = weighted_prefix(text, max_len)
    if not window:
        return ""
    sentence_end = sentence_end_before(text, len(window))
    min_sentence = min(max_len, max(20, max_len // 2))
    if sentence_end > 0:
        candidate = fit_prefix(text[:sentence_end], max_len)
        if candidate and weighted_length(candidate) >= min_sentence:
            return candidate

    # No complete sentence in range: fall back to the last word boundary so the
    # public reply does not end mid-word.
    cut = window
    if " " in cut:
        cut = cut.rsplit(" ", 1)[0]
    cut = strip_trailing_chars(cut, " \t,;:-—–…")
    if not cut:
        cut = strip_trailing_chars(window, " \t")
    if cut and cut[-1] not in ".!?…":
        cut = strip_trailing_chars(cut, " \t")
        dot_limit = max(0, max_len - weighted_length("."))
        cut = fit_prefix(cut, dot_limit)
        if not cut:
            cut = fit_prefix(window, dot_limit)
        if cut:
            cut = cut + "."
    return fit_prefix(cut, max_len)


def is_abstain(text) -> bool:
    """True for the exact sentinel, including invisible-mark-obfuscated forms."""
    if not isinstance(text, str):
        return False
    if text.strip() == ABSTAIN_SENTINEL:
        return True
    return _secret_scan_text(text).strip() == ABSTAIN_SENTINEL


def is_abstain_reply(text, signature="") -> bool:
    """True for an exact abstain sentinel, including one carrying a signature suffix."""
    if is_abstain(text):
        return True
    if not isinstance(text, str):
        return False
    resolved = validate_reply_signature(signature)
    if not resolved:
        return False
    core, had_signature = split_signature_suffix(text, resolved)
    return had_signature and is_abstain(core)


_DEFAULT_IGNORABLE_RANGES = (
    (0x00AD, 0x00AD),
    (0x034F, 0x034F),
    (0x061C, 0x061C),
    (0x115F, 0x1160),
    (0x17B4, 0x17B5),
    (0x180B, 0x180F),
    (0x200B, 0x200F),
    (0x202A, 0x202E),
    (0x2060, 0x206F),
    (0x3164, 0x3164),
    (0xFE00, 0xFE0F),
    (0xFEFF, 0xFEFF),
    (0xFFA0, 0xFFA0),
    (0x1BCA0, 0x1BCA3),
    (0x1D173, 0x1D17A),
    (0xE0000, 0xE0FFF),
)


def is_default_ignorable(char: str) -> bool:
    """True for Unicode default-ignorable format/combining characters."""
    if not isinstance(char, str) or not char:
        return False
    cp = ord(char[0])
    for start, end in _DEFAULT_IGNORABLE_RANGES:
        if start <= cp <= end:
            return True
    return False


def is_emoji_variation_selector(text: str, index: int) -> bool:
    """True when text[index] is VS15/VS16 attached to a valid emoji base/cluster."""
    if not isinstance(text, str) or index < 1 or index >= len(text):
        return False
    if text[index] not in ("\ufe0e", "\ufe0f"):
        return False
    previous = text[index - 1]
    if _is_emoji_codepoint(ord(previous)):
        return True
    return (
        previous in "0123456789#*"
        and index + 1 < len(text)
        and text[index + 1] == "\u20e3"
    )


def _secret_control_stripped(value: str) -> str:
    """Strip controls/format/default-ignorable/combining chars without NFKC."""
    out = []
    for char in value:
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if (
            is_default_ignorable(char)
            or category in ("Cf", "Cs", "Mn", "Me")
        ):
            continue
        if category in ("Cc", "Zl", "Zp"):
            out.append(" ")
            continue
        out.append(char)
    return "".join(out)


def _secret_scan_text(value: str) -> str:
    """Control/format/default-ignorable-stripped, compatibility-normalized copy."""
    return unicodedata.normalize("NFKC", _secret_control_stripped(value))


def _secret_match_sensitive(match) -> bool:
    key = (match.group("key") or "").lower()
    sep = match.group("sep") or ""
    value = match.group("val") or ""
    if key in ("authorization", "cookie"):
        return True
    if ":" not in sep and "=" not in sep and len(value) < 12:
        return False
    return True


def _scheme_match_sensitive(match) -> bool:
    sep = match.group("sep") or ""
    value = match.group("val") or ""
    if ":" in sep or "=" in sep:
        return True
    if len(value) >= 20:
        return True
    if len(value) < 12:
        return False
    return any(char.isdigit() or "A" <= char <= "Z" for char in value)


def _secret_text_matches(
    text: str, *, include_long_token: bool, strict_scheme: bool
) -> bool:
    if SECRET_ASSIGN_RE.search(text):
        return True
    for match in SECRET_RE.finditer(text):
        if _secret_match_sensitive(match):
            return True
    for match in SCHEME_SECRET_RE.finditer(text):
        if _scheme_match_sensitive(match):
            return True
    if PEM_KEY_RE.search(text) or KEYLIKE_RE.search(text):
        return True
    if strict_scheme and STRICT_SCHEME_SECRET_RE.search(text):
        return True
    if include_long_token and LONG_TOKEN_RE.search(text):
        return True
    return False


def contains_secret_like(
    value, *, include_long_token: bool = False, strict_scheme: bool = False
) -> bool:
    """Screen raw, pre-NFKC control-stripped, and NFKC-normalized copies."""
    raw = "" if value is None else str(value)
    pre = _secret_control_stripped(raw)
    normalized = unicodedata.normalize("NFKC", pre)
    options = {
        "include_long_token": include_long_token,
        "strict_scheme": strict_scheme,
    }
    return (
        _secret_text_matches(raw, **options)
        or _secret_text_matches(pre, **options)
        or _secret_text_matches(normalized, **options)
    )


def validate_reply_signature(raw) -> str:
    """Validate ``XBOT_REPLY_SIGNATURE`` fail-safe; return ``""`` when invalid/disabled.

    Trust boundary: the signature is operator-owned, single-line, <=60 weighted
    chars and <=120 raw chars, contains no URLs/bare domains or @handles (so it
    cannot bypass body mention/URL sanitization), no CR/LF/control/bidi chars,
    and no obvious secret-like token/key patterns.
    """
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raw = str(raw)
    if len(raw) > MAX_SIGNATURE_RAW_LEN:
        return ""
    signature = raw.strip()
    if not signature:
        return ""
    if is_abstain(signature):
        return ""
    for index, char in enumerate(signature):
        if char in ("\r", "\n"):
            return ""
        if char in _BIDI_CONTROLS:
            return ""
        if char in ("\ufe0e", "\ufe0f"):
            if not is_emoji_variation_selector(signature, index):
                return ""
        elif char != _ZWJ and is_default_ignorable(char):
            return ""
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if category in ("Cc", "Cs", "Zl", "Zp"):
            return ""
        if category == "Cf" and char != _ZWJ:
            return ""
    if weighted_length(signature) > MAX_SIGNATURE_LEN:
        return ""
    scan = _secret_scan_text(signature)
    if (
        has_url(signature)
        or has_url(scan)
        or _HANDLE_RE.search(signature)
        or _HANDLE_RE.search(scan)
    ):
        return ""
    if contains_secret_like(
        signature, include_long_token=True, strict_scheme=True
    ):
        return ""
    return signature


def reply_signature(env=None, profile_home=None) -> str:
    """Read and validate ``XBOT_REPLY_SIGNATURE`` (process env > profile .env)."""
    if env is not None:
        return validate_reply_signature(env.get(SIGNATURE_ENV, ""))
    raw = os.environ.get(SIGNATURE_ENV)
    if raw is None:
        try:
            import xbot_settings

            raw = xbot_settings.profile_dotenv_value(
                SIGNATURE_ENV, profile_home=profile_home
            )
        except Exception:
            raw = None
    return validate_reply_signature(raw or "")


def resolve_signature(cfg=None, profile_home=None) -> str:
    """Use a validated cfg signature when present, else read the env at call time."""
    if isinstance(cfg, dict) and "reply_signature" in cfg:
        return validate_reply_signature(cfg.get("reply_signature"))
    return reply_signature(profile_home=profile_home)


def _canonical_signature_text(value: str) -> tuple[str, list[int]]:
    """Map variation selectors to one canonical form and retain source indices."""
    chars = []
    indices = []
    for index, char in enumerate(value):
        chars.append("\ufe0f" if char in ("\ufe0e", "\ufe0f") else char)
        indices.append(index)
    return "".join(chars), indices


def _is_legitimate_trailing_emoji_mark(text: str, index: int) -> bool:
    """True for a trailing emoji variation selector/keycap/tag-cancel mark."""
    if index < 0 or index >= len(text):
        return False
    char = text[index]
    if char in ("\ufe0e", "\ufe0f"):
        if index < 1:
            return False
        previous = text[index - 1]
        if (
            previous in "0123456789#*"
            and index + 1 < len(text)
            and text[index + 1] == "\u20e3"
        ):
            return True
        return ord(previous) in _VS16_EMOJI_BASES
    if char == "\u20e3":
        if index >= 1 and text[index - 1] in "0123456789#*":
            return True
        return (
            index >= 2
            and text[index - 1] in ("\ufe0e", "\ufe0f")
            and text[index - 2] in "0123456789#*"
        )
    if char == "\U000E007F":
        cursor = index - 1
        tags = 0
        while (
            cursor >= 0
            and 0xE0020 <= ord(text[cursor]) <= 0xE007E
        ):
            cursor -= 1
            tags += 1
        return tags > 0 and cursor >= 0 and text[cursor] == "\U0001F3F4"
    return False


def _signature_suffix_core(candidate: str, suffix: str):
    canonical_text, index_map = _canonical_signature_text(candidate)
    if not canonical_text.endswith(suffix):
        return None
    start_norm = len(canonical_text) - len(suffix)
    if start_norm < 0 or start_norm >= len(index_map):
        return None
    start = index_map[start_norm]
    core = candidate[:start].rstrip()
    if not core:
        return None
    return core


def _trim_signature_match(text: str, suffix: str, *, allow_combining: bool):
    end = len(text)
    while end > 0:
        candidate = text[:end]
        core = _signature_suffix_core(candidate, suffix)
        if core is not None:
            if allow_combining and core != ABSTAIN_SENTINEL:
                return None
            return core
        char = candidate[-1]
        if char.isspace():
            end -= 1
            continue
        if _is_legitimate_trailing_emoji_mark(candidate, end - 1):
            return None
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if is_default_ignorable(char) or category in ("Cf", "Cs"):
            end -= 1
            continue
        if allow_combining and category in ("Mn", "Me"):
            end -= 1
            continue
        return None
    return None


def split_signature_suffix(text: str, signature: str) -> tuple[str, bool]:
    """Split an exact ``" " + signature`` suffix so it is never duplicated/edited.

    The appended separator form is required and a non-empty body must remain, so
    ordinary body text ending in the signature's characters is never corrupted
    (for example ``compose_signed_reply("OpenAI", "AI")``). Trailing invisible
    marks after the suffix are tried one at a time, with the suffix re-checked
    after each removal, and VS15/VS16 differences are treated as compatible.
    Legitimate trailing emoji variation selectors/keycaps/tag cancels are
    preserved rather than stripped as junk; arbitrary combining marks are only
    tolerated when the stripped result is the exact abstain sentinel.
    """
    if not text or not signature:
        return text, False
    canonical_signature, _ = _canonical_signature_text(signature)
    suffix = " " + canonical_signature
    core = _trim_signature_match(text, suffix, allow_combining=False)
    if core is not None:
        return core, True
    sentinel_core = _trim_signature_match(
        text, suffix, allow_combining=True
    )
    if sentinel_core == ABSTAIN_SENTINEL:
        return ABSTAIN_SENTINEL, True
    return text, False


def compose_signed_reply(
    body: str,
    signature: str = "",
    max_len: int = MAX_LEN,
    trim_fn=None,
) -> str:
    """Trim ``body`` to leave room for ``signature`` and append it exactly once."""
    body = str(body or "").rstrip()
    signature = validate_reply_signature(signature)
    trim = trim_fn or trim_to_budget
    if not signature:
        result = trim(body, max_len) if weighted_length(body) > max_len else body
        if weighted_length(result) > max_len:
            result = fit_prefix(result, max_len)
        return result
    core, _had_signature = split_signature_suffix(body, signature)
    if not core:
        result = trim(signature, max_len)
        if weighted_length(result) > max_len:
            result = fit_prefix(result, max_len)
        return result
    separator = " "
    reserve = weighted_length(separator + signature)
    budget = max_len - reserve
    if budget < 0:
        result = trim(signature, max_len)
        if weighted_length(result) > max_len:
            result = fit_prefix(result, max_len)
        return result
    if weighted_length(core) > budget:
        core = trim(core, budget)
    if weighted_length(core) > budget:
        core = fit_prefix(core, budget)
    core = core.rstrip()
    if not core:
        result = trim(signature, max_len)
        if weighted_length(result) > max_len:
            result = fit_prefix(result, max_len)
        return result
    result = f"{core}{separator}{signature}"
    if weighted_length(result) > max_len:
        core = fit_prefix(core, max(0, max_len - reserve))
        result = (
            f"{core}{separator}{signature}"
            if core
            else fit_prefix(trim(signature, max_len), max_len)
        )
    if weighted_length(result) > max_len:
        result = fit_prefix(result, max_len)
    return result


def transform_llm_output(
    response_text: str,
    session_id: str = "",
    model: str = "",
    platform: str = "",
    **kwargs,
) -> str | None:
    """Hermes ``transform_llm_output`` hook: enforce the X reply budget.

    Returns the trimmed text when the reply is over budget on an X turn, otherwise
    ``None`` (leave the text unchanged). Never raises: a failing hook must not
    withhold the reply.
    """
    try:
        if (platform or "").strip().lower() != PLATFORM_KEY:
            return None
        if not isinstance(response_text, str) or not response_text:
            return None
        if is_abstain(response_text):
            return None
        passed_signature = kwargs.get("signature")
        if passed_signature is not None:
            signature = validate_reply_signature(passed_signature)
        else:
            signature = reply_signature(
                profile_home=kwargs.get("profile_home")
            )
        if signature:
            budget = reply_body_budget(signature=signature)
            core, had_signature = split_signature_suffix(response_text, signature)
            target = core if had_signature else response_text
            if weighted_length(target) <= budget:
                return None
            trimmed_target = trim_to_budget(target, budget)
            if weighted_length(trimmed_target) > budget:
                trimmed_target = fit_prefix(trimmed_target, budget)
            if had_signature:
                if not trimmed_target:
                    return None
                trimmed = f"{trimmed_target.rstrip()} {signature}"
            else:
                trimmed = trimmed_target
        else:
            if weighted_length(response_text) <= MAX_LEN:
                return None
            trimmed = trim_to_budget(response_text, MAX_LEN)
        if weighted_length(trimmed) > MAX_LEN:
            trimmed = fit_prefix(trimmed, MAX_LEN)
        if not trimmed or trimmed == response_text:
            return None
        log.info(
            "xbot reply budget: trimmed %d weighted chars to %d at a sentence boundary",
            weighted_length(response_text),
            weighted_length(trimmed),
        )
        return trimmed
    except Exception as exc:  # noqa: BLE001 - never withhold a reply on a hook error
        log.warning("xbot reply budget hook failed: %s", exc)
        return None
