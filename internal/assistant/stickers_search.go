package assistant

import (
	"slices"
	"sort"
	"strings"
	"unicode"
)

// tradToSimpRune maps Traditional Chinese characters commonly seen in chat,
// emotions, animals, and dev prompts to their Simplified Chinese equivalents
// so Traditional queries match Simplified sticker metadata and vice versa.
var tradToSimpRune = map[rune]rune{
	'係': '系', '來': '来', '個': '个', '們': '们', '優': '优', '傷': '伤',
	'傳': '传', '偽': '伪', '儲': '储', '內': '内', '兩': '两', '寫': '写',
	'別': '别', '動': '动', '勸': '劝', '勵': '励', '區': '区', '單': '单',
	'嗚': '呜', '嗎': '吗', '嗆': '呛', '嘆': '叹', '嚇': '吓', '囉': '啰',
	'嚴': '严', '圖': '图', '壓': '压', '壞': '坏', '場': '场', '塊': '块',
	'塗': '涂', '備': '备', '夠': '够', '夢': '梦', '誇': '夸', '夾': '夹',
	'實': '实', '審': '审', '專': '专', '對': '对', '導': '导', '尷': '尴',
	'屆': '届', '歲': '岁', '師': '师', '帶': '带', '幫': '帮', '幹': '干',
	'幾': '几', '庫': '库', '應': '应', '張': '张', '強': '强', '彈': '弹',
	'當': '当', '錄': '录', '後': '后', '從': '从', '復': '复', '徹': '彻',
	'憶': '忆', '懟': '怼', '態': '态', '愛': '爱', '憂': '忧', '悶': '闷',
	'慶': '庆', '憑': '凭', '憲': '宪', '戰': '战', '戲': '戏', '戶': '户',
	'擁': '拥', '撥': '拨', '舉': '举', '揮': '挥', '損': '损', '搖': '摇',
	'擺': '摆', '擠': '挤', '摟': '搂', '撫': '抚', '撐': '撑', '撲': '扑',
	'掃': '扫', '護': '护', '擊': '击', '擋': '挡', '換': '换', '搶': '抢',
	'拋': '抛', '掙': '挣', '掛': '挂', '據': '据', '搞': '搞', '搬': '搬',
	'撕': '撕', '播': '播', '撒': '撒', '敵': '敌', '數': '数', '斷': '断',
	'無': '无', '時': '时', '書': '书', '會': '会', '條': '条', '極': '极',
	'構': '构', '標': '标', '模': '模', '機': '机', '欄': '栏', '檔': '档',
	'檢': '检', '歡': '欢', '歎': '叹', '氣': '气', '沒': '没', '沖': '冲',
	'況': '况', '灑': '洒', '涼': '凉', '淚': '泪', '淺': '浅', '測': '测',
	'準': '准', '溫': '温', '滿': '满', '滾': '滚', '漢': '汉', '漲': '涨',
	'潔': '洁', '潰': '溃', '潑': '泼', '濃': '浓', '濕': '湿', '濟': '济',
	'濤': '涛', '燈': '灯', '燒': '烧', '燙': '烫', '熱': '热', '燦': '灿',
	'爛': '烂', '牆': '墙', '狀': '状', '猶': '犹', '獨': '独', '獄': '狱',
	'獵': '猎', '獸': '兽', '獻': '献', '獎': '奖', '現': '现', '畫': '画',
	'異': '异', '瘋': '疯', '癡': '痴', '癒': '愈', '發': '发', '皺': '皱',
	'盤': '盘', '著': '着', '睏': '困', '睜': '睁', '瞞': '瞒', '禮': '礼',
	'離': '离', '種': '种', '稱': '称', '穩': '稳', '窮': '穷', '窺': '窥',
	'窩': '窝', '筆': '笔', '管': '管', '範': '范', '簡': '简', '簽': '签',
	'級': '级', '純': '纯', '紙': '纸', '紋': '纹', '納': '纳', '細': '细',
	'終': '终', '組': '组', '結': '结', '絕': '绝', '給': '给', '絲': '丝',
	'經': '经', '綠': '绿', '維': '维', '網': '网', '緊': '紧', '線': '线',
	'編': '编', '緩': '缓', '練': '练', '縫': '缝', '縮': '缩', '總': '总',
	'績': '绩', '續': '续', '羨': '羡', '義': '义', '習': '习', '聯': '联',
	'聰': '聪', '聲': '声', '職': '职', '聽': '听', '腦': '脑', '腳': '脚',
	'脫': '脱', '臉': '脸', '膩': '腻', '致': '致', '與': '与', '興': '兴',
	'舊': '旧', '葉': '叶', '蓋': '盖', '藍': '蓝', '藥': '药', '蘇': '苏',
	'處': '处', '虛': '虚', '號': '号', '虧': '亏', '蟲': '虫', '衝': '冲',
	'裝': '装', '補': '补', '裡': '里', '褲': '裤', '襪': '袜', '見': '见',
	'規': '规', '視': '视', '覺': '觉', '觀': '观', '觸': '触', '計': '计',
	'訊': '讯', '討': '讨', '記': '记', '設': '设', '許': '许', '訴': '诉',
	'診': '诊', '評': '评', '詞': '词', '試': '试', '詩': '诗', '話': '话',
	'該': '该', '詳': '详', '語': '语', '誤': '误', '說': '说', '誰': '谁',
	'課': '课', '調': '调', '談': '谈', '請': '请', '論': '论', '諷': '讽',
	'諸': '诸', '諾': '诺', '謀': '谋', '謊': '谎', '謎': '谜', '講': '讲',
	'謝': '谢', '謹': '谨', '證': '证', '識': '识', '譜': '谱', '譯': '译',
	'議': '议', '讓': '让', '讚': '赞', '貓': '猫', '負': '负', '財': '财',
	'貧': '贫', '貨': '货', '貪': '贪', '責': '责', '貴': '贵', '買': '买',
	'費': '费', '貼': '贴', '賀': '贺', '資': '资', '賭': '赌', '賞': '赏',
	'賜': '赐', '賠': '赔', '賣': '卖', '賴': '赖', '賺': '赚', '賽': '赛',
	'贈': '赠', '贊': '赞', '贏': '赢', '趕': '赶', '軟': '软', '輕': '轻',
	'較': '较', '載': '载', '輸': '输', '轉': '转', '輪': '轮', '轟': '轰',
	'辭': '辞', '辦': '办', '農': '农', '邊': '边', '這': '这', '連': '连',
	'進': '进', '遠': '远', '違': '违', '遙': '遥', '遲': '迟', '適': '适',
	'選': '选', '遺': '遗', '還': '还', '郵': '邮', '醜': '丑', '醫': '医',
	'醬': '酱', '釋': '释', '針': '针', '釣': '钓', '銀': '银', '銅': '铜',
	'錯': '错', '錢': '钱', '鍋': '锅', '鍛': '锻', '鎮': '镇', '鏡': '镜',
	'鐘': '钟', '鐵': '铁', '鑽': '钻', '長': '长', '門': '门', '閉': '闭',
	'開': '开', '閒': '闲', '間': '间', '關': '关', '陰': '阴', '陳': '陈',
	'陽': '阳', '隊': '队', '階': '阶', '際': '际', '隱': '隐', '難': '难',
	'雲': '云', '電': '电', '霧': '雾', '靈': '灵', '靜': '静', '響': '响',
	'頂': '顶', '順': '顺', '須': '须', '預': '预', '領': '领', '頭': '头',
	'頻': '频', '顆': '颗', '題': '题', '顏': '颜', '願': '愿', '顛': '颠',
	'類': '类', '顧': '顾', '顯': '显', '風': '风', '飄': '飘', '飛': '飞',
	'飯': '饭', '飲': '饮', '飽': '饱', '餅': '饼', '養': '养', '餓': '饿',
	'館': '馆', '馬': '马', '驚': '惊', '驗': '验', '騙': '骗', '體': '体',
	'髮': '发', '鬆': '松', '魚': '鱼', '鳥': '鸟', '雞': '鸡', '鴨': '鸭',
	'鵝': '鹅', '鹹': '咸', '麵': '面', '黃': '黄', '點': '点', '齊': '齐',
	'齒': '齿', '龍': '龙', '龜': '龟', '啟': '启', '啞': '哑', '噁': '恶',
	'噓': '嘘', '帥': '帅', '靚': '靓', '癲': '癫', '頹': '颓', '喪': '丧',
	'鬱': '郁', '懼': '惧', '慫': '怂', '愜': '惬', '颯': '飒', '悅': '悦',
	'戀': '恋', '暈': '晕', '厭': '厌', '煩': '烦', '惱': '恼', '惡': '恶',
	'乾': '干', '髒': '脏', '亂': '乱', '懶': '懒', '雜': '杂', '複': '复',
	'認': '认', '業': '业', '週': '周', '劃': '划', '達': '达', '統': '统',
	'錶': '表', '閃': '闪', '輝': '辉', '華': '华', '麗': '丽', '緻': '致',
	'謬': '谬', '麼': '么', '豬': '猪', '聖': '圣', '墊': '垫', '勢': '势',
	'廚': '厨', '壺': '壶', '劍': '剑', '槍': '枪', '砲': '炮', '鋪': '铺',
	'橋': '桥', '艦': '舰', '煙': '烟', '塵': '尘', '磚': '砖', '寶': '宝',
	'圓': '圆', '彎': '弯', '噴': '喷', '澆': '浇', '燉': '炖',
	'剝': '剥', '毀': '毁', '殺': '杀', '滅': '灭', '尋': '寻', '刪': '删',
	'遞': '递', '罰': '罚', '託': '托', '敗': '败', '禿': '秃', '勁': '劲',
	'厲': '厉', '鋒': '锋', '碼': '码', '慘': '惨',
}

// foldStickerCJK lowercases ASCII and maps common Traditional Chinese characters
// to Simplified Chinese equivalents for deterministic cross-script matching.
func foldStickerCJK(s string) string {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(lower))
	for _, r := range lower {
		if simp, ok := tradToSimpRune[r]; ok {
			b.WriteRune(simp)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// stickerSynonymGroups defines normalized (lowercase, simplified) bilingual mood/concept groups.
// Keep groups distinct where possible so direct exact matches remain sharp.
var stickerSynonymGroups = [][]string{
	{"speechless", "无语", "尴尬", "摊手", "无奈", "喝茶", "看戏"},
	{"shocked", "surprised", "wtf", "震惊", "惊讶", "惊呆", "离谱", "荒谬", "大坑", "过载"},
	{"happy", "yay", "cheer", "celebrate", "开心", "欢呼", "庆祝", "发版", "打call", "微笑", "甜笑"},
	{"love", "heart", "cute", "hug", "cuddle", "爱心", "贴贴", "喜欢", "喜爱", "卖萌", "可爱", "软萌", "治愈", "捧心"},
	{"thanks", "thank", "thx", "感谢", "谢谢", "多谢", "感恩"},
	{"angry", "mad", "rage", "annoyed", "生气", "气死", "炸毛", "抓狂", "哼", "吐槽", "哈气"},
	{"sad", "cry", "sorry", "comfort", "伤心", "难过", "委屈", "安慰", "抱歉", "对不起", "哭"},
	{"tired", "sleepy", "exhausted", "overloaded", "累", "困", "回血", "咖啡", "摸鱼", "摆烂"},
	{"cool", "smug", "proud", "boss", "酷", "墨镜", "坏笑", "大佬", "战神", "不愧是我", "气场", "淡定"},
	{"ok", "yes", "agree", "approve", "good", "nice", "好呀", "没问题", "通过", "放行", "点赞", "收到", "明白"},
	{"no", "reject", "nope", "refuse", "拒绝", "不去", "不行", "告辞", "别走"},
	{"cat", "kitty", "neko", "meow", "猫", "猫娘", "猫爪", "肉垫", "喵"},
	{"coffee", "tea", "drink", "milk", "喝茶", "奶茶", "下午茶"},
	{"work", "code", "coding", "bug", "debug", "ship", "deploy", "编码", "代码", "测试", "启动", "工作"},
	{"bye", "goodbye", "leave", "告辞", "再见", "拜拜"},
	{"hi", "hello", "greet", "morning", "打招呼", "早安", "你好"},
	{"secret", "peek", "watch", "observe", "观察", "围观", "吃瓜", "嘘", "偷笑"},
	{"confused", "huh", "question", "guess", "困惑", "你猜", "问号", "疑惑"},
}

var stickerGenericBrowseWords = map[string]bool{
	"sticker":  true,
	"stickers": true,
	"贴图":       true,
	"表情":       true,
	"表情包":      true,
	"图库":       true,
	"pack":     true,
	"packs":    true,
	"all":      true,
	"*":        true,
	"any":      true,
	"list":     true,
	"browse":   true,
	"new":      true,
	"newest":   true,
	"latest":   true,
	"recent":   true,
	"全部":       true,
	"所有":       true,
	"新":        true,
	"最新":       true,
	"新贴图":      true,
	"全部贴图":     true,
	"全部表情":     true,
}

func isWildcardStickerPack(pack string) bool {
	p := foldStickerCJK(pack)
	return p == "" || p == "*" || p == "all" || p == "any" || p == "全部" || p == "所有"
}

func isGenericStickerBrowseQuery(queryTokens, wantTags []string) bool {
	if len(queryTokens) == 0 && len(wantTags) == 0 {
		return true
	}
	seenToken := false
	for _, tok := range queryTokens {
		f := foldStickerCJK(tok)
		if f == "" {
			continue
		}
		seenToken = true
		if !stickerGenericBrowseWords[f] {
			return false
		}
	}
	for _, tag := range wantTags {
		f := foldStickerCJK(tag)
		if f == "" {
			continue
		}
		seenToken = true
		if !stickerGenericBrowseWords[f] {
			return false
		}
	}
	return seenToken
}

func expandStickerSynonyms(tokens []string) []string {
	if len(tokens) == 0 {
		return nil
	}
	origSet := make(map[string]bool, len(tokens))
	foldedInputs := make([]string, 0, len(tokens))
	for _, t := range tokens {
		f := foldStickerCJK(t)
		if f == "" {
			continue
		}
		if !origSet[f] {
			origSet[f] = true
			foldedInputs = append(foldedInputs, f)
		}
	}
	outSet := make(map[string]bool)
	var out []string
	for _, group := range stickerSynonymGroups {
		matchedGroup := false
		for _, tok := range foldedInputs {
			if slices.Contains(group, tok) {
				matchedGroup = true
				break
			}
		}
		if !matchedGroup {
			continue
		}
		for _, candidate := range group {
			if origSet[candidate] || outSet[candidate] {
				continue
			}
			outSet[candidate] = true
			out = append(out, candidate)
		}
	}
	return out
}

func selectDiverseStickers(items []Sticker, limit int) []Sticker {
	if len(items) == 0 || limit <= 0 {
		return nil
	}
	byPack := make(map[string][]Sticker)
	var packNames []string
	for _, st := range items {
		key := strings.ToLower(strings.TrimSpace(st.Pack))
		if _, ok := byPack[key]; !ok {
			packNames = append(packNames, key)
		}
		byPack[key] = append(byPack[key], st)
	}
	sort.Strings(packNames)
	for _, p := range packNames {
		list := byPack[p]
		sort.Slice(list, func(i, j int) bool {
			li, lj := list[i].LastUsedAt, list[j].LastUsedAt
			if (li == nil) != (lj == nil) {
				return li == nil
			}
			if li != nil && lj != nil && !li.Equal(*lj) {
				return li.Before(*lj)
			}
			if list[i].UseCount != list[j].UseCount {
				return list[i].UseCount < list[j].UseCount
			}
			if !list[i].CreatedAt.Equal(list[j].CreatedAt) {
				return list[i].CreatedAt.After(list[j].CreatedAt)
			}
			return list[i].ID < list[j].ID
		})
		byPack[p] = list
	}

	out := make([]Sticker, 0, min(limit, len(items)))
	idx := 0
	for len(out) < limit {
		progressed := false
		for _, p := range packNames {
			list := byPack[p]
			if idx < len(list) {
				out = append(out, list[idx])
				progressed = true
				if len(out) >= limit {
					break
				}
			}
		}
		if !progressed {
			break
		}
		idx++
	}
	return out
}

func isASCIIAlphaNumRune(r rune) bool {
	return r <= unicode.MaxASCII && (unicode.IsLetter(r) || unicode.IsDigit(r))
}
