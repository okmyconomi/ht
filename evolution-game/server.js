'use strict';
/* 《进化》多人同服服务器 —— 按完整策划案重写
 * Node + ws + better-sqlite3，服务器权威模拟。单文件。
 * env: PORT(3100) HOST(0.0.0.0) DAY_SEC(1200) NIGHT_SEC(600) SLEEP_SEC(600) ADMIN(1 开启管理员指令) DATA_DIR(默认 ./data)
 * 村子权限: role chief村长/vice副村长(不限人数,可带分配的兵)/member成员/guest独立玩家; 村长 token 存 world KV chiefToken
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const Database = require('better-sqlite3');

const PORT = parseInt(process.env.PORT || '3100', 10);
const HOST = process.env.HOST || '0.0.0.0';
const DAY_SEC = Math.max(10, parseFloat(process.env.DAY_SEC || '1200'));
const NIGHT_SEC = Math.max(5, parseFloat(process.env.NIGHT_SEC || '600'));
const SLEEP_SEC = Math.max(5, parseFloat(process.env.SLEEP_SEC || '600'));
const DUSK_SEC = Math.min(240, DAY_SEC * 0.2);
const ADMIN = process.env.ADMIN === '1';
const MAP_R = 62;               // 世界半径
const CORE_R = 9;               // 野生动物禁区半径
const RALLY_R = 7.5;            // 集合画圈半径（适中不罩屏）
const MAX_VILLAGERS = 36;       // 村民渲染/实体上限（人口数值可更高）
const TICK_MS = 50, SNAP_MS = 200, SAVE_MS = 30000; // 快照 5 次/秒（带宽优化，客户端插值平滑）

/* ================= 静态定义 ================= */
const ERAS = [
  { name: '周口店', years: '一万年前', core: '篝火', nights: 2, tech: 2, pop: 16, coreHp: 1000, boom: '火种觉醒', title: '周口店猎手' },
  { name: '贾湖', years: '九千年前', core: '篝火', nights: 2, tech: 6, pop: 26, coreHp: 1400, boom: '农耕革命', title: '贾湖陶匠' },
  { name: '换种子·彩陶', years: '八千至七千年前', core: '祭坛篝火', nights: 2, tech: 11, pop: 38, coreHp: 1900, boom: '彩陶之光', title: '彩陶传人' },
  { name: '红山', years: '五千五百年前', core: '女神庙', nights: 3, tech: 18, pop: 44, coreHp: 2600, boom: '玉器天启', title: '红山祭司' },
  { name: '虞', years: '约四千三百年前', core: '祭坛', nights: 3, tech: 22, pop: 50, coreHp: 3400, boom: '治水伟业', title: '治水功臣' },
  { name: '夏', years: '约四千一百年前', core: '王宫', nights: 3, tech: 26, pop: 56, coreHp: 4300, boom: '青铜初鸣', title: '夏王庭臣' },
  { name: '商', years: '约三千六百年前', core: '宗庙', nights: 3, tech: 30, pop: 62, coreHp: 5300, boom: '甲骨天启', title: '商代贞人' },
  { name: '周', years: '约三千一百年前', core: '太庙', nights: 3, tech: 34, pop: 68, coreHp: 6400, boom: '礼乐大成', title: '周室大夫' },
  { name: '春秋战国', years: '约两千七百年前', core: '宫殿', nights: 3, tech: 38, pop: 74, coreHp: 7600, boom: '百家争鸣', title: '纵横名士' },
  { name: '秦汉', years: '约两千二百年前', core: '未央宫', nights: 3, tech: 42, pop: 80, coreHp: 9000, boom: '大一统红利', title: '大汉将军' },
  { name: '三国', years: '一千八百年前', core: '军帐', nights: 3, tech: 46, pop: 86, coreHp: 10500, boom: '群雄并起', title: '三国名将' },
];
// 31 种资源：key -> [中文名, 市场基准价(0=不可交易)]，18 种可交易
const RES = {
  wood: ['木头', 2], stone: ['石头', 2], bone: ['骨头', 0], fruit: ['苹果野果', 2], shell: ['贝壳', 0],
  meat: ['鹿肉', 5], boarMeat: ['野猪肉', 5], fishMeat: ['鱼肉', 4], birdMeat: ['鸟肉', 4], dogMeat: ['野狗肉', 4],
  millet: ['粟米', 4], wheat: ['野生小麦', 4], egg: ['鸡蛋', 3],
  milletSeed: ['粟种', 0], wheatSeed: ['小麦种', 0], fruitSeed: ['果种', 0],
  pottery: ['陶器', 8], hide: ['兽皮', 6], salt: ['盐', 10], copper: ['铜', 14], iron: ['铁', 18],
  gold: ['金', 40], jade: ['玉', 30], horse: ['马', 0], silk: ['丝', 24], herb: ['草药', 0],
  wine: ['酒', 20], jadeWare: ['玉饰', 60], weapon: ['铁兵', 45], armor: ['皮甲', 35], coin: ['铜钱', 0],
};
const RES_KEYS = Object.keys(RES);
const FOOD_KEYS = ['meat', 'boarMeat', 'fishMeat', 'birdMeat', 'dogMeat', 'millet', 'wheat', 'fruit', 'egg'];
const JOBS = {
  hunter: '猎手', gatherer: '采集者', logger: '伐木工', quarryman: '采石工', reclaimer: '开垦者',
  farmer: '农夫', herder: '牧人', craftsman: '工匠', soldier: '士兵',
};
const JOB_ERA = { hunter: 0, gatherer: 0, logger: 0, quarryman: 0, reclaimer: 1, farmer: 1, herder: 1, craftsman: 2, soldier: 0 };
const BUILDS = {
  fence:      { name: '木栅栏', cost: { wood: 2 }, hp: 160, era: 0, desc: '围合防线', row: true, eraNames: ['木栅栏', '木栅栏', '木栅栏', '木栅栏', '木栅栏', '木栅栏', '木栅栏', '木栅栏', '木栅栏', '长城墙段', '营寨栅栏'] },
  tower:      { name: '箭塔', cost: { wood: 6, stone: 4 }, hp: 220, era: 0, desc: '射程9.5 伤害15，要有人驻守(2.4内)才射箭' },
  campfire:   { name: '篝火', cost: { wood: 3, stone: 2 }, hp: 120, era: 0, desc: '半径4回血' },
  house:      { name: '房屋', cost: { wood: 8, stone: 4 }, hp: 340, era: 0, desc: '+8人口上限，半径3.5回血', eraNames: ['茅草屋', '半地穴屋', '彩陶村屋', '石基房屋', '夯土民居', '王城民居', '商邑民居', '周村民居', '战国民居', '汉代民居', '三国军屯'] },
  field:      { name: '粟田', cost: { wood: 3 }, hp: 90, era: 1, tech: 'milletFarm', desc: '种植地块，右键播种/收获' },
  pen:        { name: '兽栏', cost: { wood: 8 }, hp: 200, era: 1, tech: 'domesticate', desc: '养家猪/狗/鸡，喂食加快产出' },
  kiln:       { name: '陶窑', cost: { wood: 6, stone: 6 }, hp: 260, era: 2, tech: 'kilnTech', desc: '自动烧陶器(耗木)' },
  rammedWall: { name: '夯土墙', cost: { stone: 3, wood: 1 }, hp: 460, era: 2, tech: 'rammedTech', desc: '防线升级', row: true },
  stoneWall:  { name: '石墙', cost: { stone: 5 }, hp: 780, era: 3, tech: 'stoneWallTech', desc: '防线升级', row: true },
  jadeWorkshop: { name: '磨玉工坊', cost: { wood: 6, stone: 6 }, hp: 300, era: 3, tech: 'jadeWorkshopTech', desc: '自动磨玉(耗石)' },
};
const ARTIFACTS = [
  ['打制石器', 0, '漫剧第1集'], ['骨针', 0, '漫剧第2集'],
  ['贾湖红陶罐', 1, '漫剧第5集'], ['七孔骨笛', 1, '漫剧《第一支笛子》'], ['龟甲', 1, '漫剧第6集'],
  ['磁山碳化粟', 2, '漫剧第7集'], ['半坡鱼纹彩陶', 2, '漫剧第8集'],
  ['牛河梁玉猪龙', 3, '漫剧《玉龙》'],
  ['治水圭表', 4, '漫剧待拍'], ['绿松石龙形器', 5, '漫剧待拍'], ['甲骨卜辞', 6, '漫剧待拍'],
  ['何尊', 7, '漫剧待拍'], ['越王勾践剑', 8, '漫剧待拍'], ['兵马俑', 9, '漫剧待拍'], ['诸葛连弩', 10, '漫剧待拍'],
].map((a, i) => ({ id: i, name: a[0], era: a[1], ep: a[2] }));
const SITES = {
  river: { name: '河边', desc: '粟田产量+50%' }, plain: { name: '草原', desc: '家畜产出+50%' },
  mountain: { name: '山脚', desc: '采石翻倍' }, forest: { name: '林地', desc: '伐木翻倍' },
};
/* 科技 54 项五线：[id, 名, 时代, 造价, 效果, 说明]，同线前置为上一项 */
const TECH_LINES = {
  survival: ['生存', [
    ['hideCloth', '兽皮衣', 0, { wood: 10, hide: 3 }, { hp: 10 }, '全族生命+10'],
    ['fireKeeping', '守火种', 0, { wood: 15 }, { coreHp: 100 }, '核心血量+100'],
    ['milletFarm', '粟作农耕', 1, { fruit: 10, milletSeed: 3 }, { farm: 0.2 }, '解锁开垦/粟田，农产+20%'],
    ['domesticate', '驯化家畜', 1, { fruit: 15, hide: 2 }, { livestock: 0.3 }, '解锁兽栏饲养，家畜产出+30%'],
    ['redPottery', '红陶储粮', 1, { wood: 10, stone: 10 }, { yield: 0.05 }, '全产出+5%'],
    ['potteryStore', '陶仓', 2, { pottery: 10, wood: 20 }, { housing: 4 }, '人口上限+4'],
    ['granary', '粮仓', 3, { wood: 40, stone: 20, pottery: 10 }, { farm: 0.2 }, '农产+20%'],
    ['floodControl', '大禹治水', 4, { wood: 50, stone: 40 }, { farm: 0.4, coreHp: 200 }, '农产+40%，核心+200'],
    ['calendar', '圭表历法', 4, { stone: 30, jade: 2 }, { yield: 0.1 }, '全产出+10%'],
    ['irrigation', '灌溉渠', 6, { stone: 50, wood: 30 }, { farm: 0.3 }, '农产+30%'],
    ['reform', '变法图强', 8, { coin: 50, millet: 50 }, { yield: 0.15, morale: 5 }, '全产出+15%，人心+5'],
    ['tuntian', '屯田制', 10, { wood: 80, millet: 50 }, { farm: 0.5 }, '农产+50%'],
  ]],
  build: ['建造', [
    ['fenceCraft', '栅栏加固', 0, { wood: 20 }, { wallHp: 0.3 }, '墙/栅栏血量+30%'],
    ['houseCraft', '茅屋营造', 0, { wood: 25, stone: 10 }, { housing: 4 }, '人口上限+4'],
    ['kilnTech', '陶窑', 2, { stone: 30, wood: 20 }, {}, '解锁陶窑建筑'],
    ['rammedTech', '夯土墙', 2, { stone: 30, wood: 10 }, {}, '解锁夯土墙'],
    ['towerUpgrade', '箭塔强化', 3, { wood: 40, stone: 30 }, { towerRange: 3.5, towerDmg: 0.5 }, '箭塔射程+3.5，伤害×1.5'],
    ['stoneWallTech', '石墙', 3, { stone: 50 }, {}, '解锁石墙'],
    ['jadeWorkshopTech', '磨玉工坊', 3, { wood: 30, stone: 30, jade: 2 }, {}, '解锁磨玉工坊'],
    ['cityWall', '王城城墙', 5, { stone: 80 }, { wallHp: 0.5, coreHp: 300 }, '墙血+50%，核心+300'],
    ['bronzeWorkshop', '青铜作坊', 6, { copper: 20, stone: 40 }, { craft: 0.3 }, '工匠加工+30%'],
    ['greatWall', '长城防线', 9, { stone: 150, wood: 50 }, { wallHp: 0.8, coreHp: 500 }, '墙血+80%，核心+500'],
    ['campFort', '营寨工事', 10, { wood: 80, stone: 60 }, { towerDmg: 0.3, wallHp: 0.3 }, '箭塔伤害+30%，墙血+30%'],
  ]],
  weapon: ['武器', [
    ['stoneSpear', '石矛', 0, { wood: 10, bone: 2 }, { dmg: 0.15 }, '全族伤害+15%'],
    ['boneFlute', '七孔骨笛', 1, { bone: 5, wood: 10 }, { flute: 1 }, '骨笛可惊退野兽、安抚人心'],
    ['bow', '弓箭', 2, { wood: 30, hide: 5 }, { dmg: 0.2, archer: 0.3 }, '伤害+20%，弓兵克快+30%'],
    ['copperSpear', '铜矛', 4, { copper: 10, wood: 20 }, { dmg: 0.25 }, '伤害+25%'],
    ['bronze', '青铜兵器', 5, { copper: 25 }, { dmg: 0.3 }, '伤害+30%'],
    ['chariot', '战车', 6, { copper: 30, wood: 40, horse: 2 }, { dmg: 0.25, speed: 0.05 }, '伤害+25%，移速+5%'],
    ['iron', '铁器', 7, { iron: 25 }, { dmg: 0.35 }, '伤害+35%'],
    ['crossbow', '弩', 8, { iron: 30, wood: 40 }, { dmg: 0.3, towerDmg: 0.2 }, '伤害+30%，箭塔+20%'],
    ['cavalry', '骑兵', 8, { horse: 5, iron: 20 }, { dmg: 0.25, speed: 0.1 }, '伤害+25%，移速+10%'],
    ['ironCavalry', '铁骑', 9, { iron: 40, horse: 8 }, { dmg: 0.4 }, '伤害+40%'],
    ['zhugeCrossbow', '诸葛连弩', 10, { iron: 50, wood: 50 }, { dmg: 0.4, towerDmg: 0.3 }, '伤害+40%，箭塔+30%'],
    ['eliteArmor', '精铁甲', 10, { iron: 60, hide: 20 }, { hp: 40 }, '全族生命+40'],
  ]],
  faith: ['信仰', [
    ['fireRite', '篝火祭祀', 0, { wood: 15, fruit: 5 }, { morale: 5, coreHp: 50 }, '人心+5，核心+50'],
    ['ancestorRite', '祖先崇拜', 1, { pottery: 5, fruit: 10 }, { morale: 5 }, '人心+5'],
    ['jadeRite', '玉礼', 3, { jade: 5 }, { morale: 8, nightlyCoin: 2 }, '人心+8，每夜进账'],
    ['altarRite', '祭坛大典', 4, { jade: 8, pottery: 10 }, { morale: 8, coreHp: 150 }, '人心+8，核心+150'],
    ['oracle', '甲骨占卜', 6, { bone: 20, jade: 5 }, { yield: 0.1, morale: 5 }, '产出+10%，人心+5'],
    ['ritualMusic', '礼乐制度', 7, { jade: 10, pottery: 20 }, { morale: 10, nightlyCoin: 5 }, '人心+10，每夜进账'],
    ['hundredSchools', '百家争鸣', 8, { coin: 40, wine: 10 }, { yield: 0.15 }, '全产出+15%'],
    ['mandate', '天命所归', 9, { jade: 20, gold: 5 }, { coreHp: 400, morale: 10 }, '核心+400，人心+10'],
    ['alliance', '联盟合纵', 10, { coin: 80, wine: 20 }, { dmg: 0.2, morale: 10 }, '伤害+20%，人心+10'],
  ]],
  trade: ['贸易', [
    ['barter', '以物易物', 0, { fruit: 10, shell: 5 }, { trade: 0.1 }, '贸易价+10%'],
    ['potteryTrade', '以陶换种', 2, { pottery: 10 }, { trade: 0.15, seed: 0.5 }, '贸易+15%，种子掉率+50%'],
    ['saltTrade', '盐路', 3, { salt: 10, shell: 20 }, { trade: 0.15, nightlyCoin: 2 }, '贸易+15%，每夜进账'],
    ['tribute', '朝贡体系', 4, { jade: 5, pottery: 10 }, { nightlyCoin: 4 }, '每夜朝贡进账'],
    ['market', '市集', 5, { wood: 40, pottery: 15 }, { trade: 0.2, nightlyCoin: 3 }, '贸易+20%，每夜进账'],
    ['shellMoney', '贝币贸易', 6, { shell: 50, pottery: 20 }, { trade: 0.25, nightlyCoin: 5 }, '贸易+25%，每夜进账'],
    ['coinMoney', '铜钱铸造', 7, { copper: 30 }, { trade: 0.25, nightlyCoin: 6 }, '贸易+25%，每夜进账'],
    ['silkTrade', '丝绸贸易', 8, { silk: 10 }, { trade: 0.3, nightlyCoin: 8 }, '贸易+30%，每夜进账'],
    ['bookSame', '书同文', 9, { coin: 60 }, { trade: 0.2, nightlyCoin: 8, yield: 0.05 }, '贸易+20%，每夜进账'],
    ['silkRoad', '丝绸之路', 9, { silk: 20, horse: 3 }, { trade: 0.4, nightlyCoin: 15 }, '贸易+40%，每夜进账'],
  ]],
};
const TECHS = {};
for (const [line, [lineName, list]] of Object.entries(TECH_LINES)) {
  list.forEach((t, i) => {
    TECHS[t[0]] = { id: t[0], name: t[1], line, lineName, era: t[2], cost: t[3], fx: t[4], desc: t[5], pre: i ? list[i - 1][0] : null };
  });
}
const ANIMALS = {
  deer:    { hp: 60, dmg: 0, speed: 5.2, yield: { meat: 4, hide: 1, bone: 1 }, flee: true },
  boar:    { hp: 110, dmg: 9, speed: 3.8, yield: { boarMeat: 5, hide: 1, bone: 1 } },
  wolf:    { hp: 80, dmg: 11, speed: 5.6, yield: { dogMeat: 3, hide: 1, bone: 1 } },
  chicken: { hp: 25, dmg: 0, speed: 4.2, yield: { birdMeat: 2, egg: 1 }, flee: true },
  mammoth: { hp: 900, dmg: 26, speed: 2.6, yield: { meat: 30, bone: 10, hide: 5 } },
};
const BEASTS = {
  wolf:     { hp: 70, dmg: 8, speed: 5.4, yield: { dogMeat: 2, hide: 1 }, fast: true },
  boar:     { hp: 120, dmg: 10, speed: 3.9, yield: { boarMeat: 4, hide: 1 } },
  bear:     { hp: 320, dmg: 18, speed: 3.4, yield: { meat: 8, hide: 3, bone: 2 }, heavy: true, drop: 0.6 },
  boarKing: { hp: 520, dmg: 24, speed: 3.6, yield: { boarMeat: 12, hide: 3, bone: 3 }, heavy: true, drop: 0.6 },
  raider:   { hp: 110, dmg: 12, speed: 4.6, yield: { shell: 3, fruit: 2 }, fast: true },
  tribesman:{ hp: 160, dmg: 15, speed: 4.4, yield: { shell: 5, hide: 1 }, drop: 0.18 },
  chief:    { hp: 700, dmg: 30, speed: 3.8, yield: { shell: 20, jade: 1, hide: 2 }, heavy: true, drop: 1 },
  general:  { hp: 950, dmg: 36, speed: 4.2, yield: { coin: 30, iron: 3 }, heavy: true, drop: 1 },
};
const RARITIES = [['普通', 46, '#e8e8e8'], ['精良', 28, '#5fd35f'], ['稀有', 16, '#4da6ff'], ['史诗', 7, '#b45cff'], ['传说', 3, '#ff9a1f']];
const EQUIP_NAMES = {
  weapon: ['石斧', '骨矛', '彩陶战斧', '玉斧', '铜矛', '青铜剑', '商王钺', '周王剑', '越王勾践剑', '汉环首刀', '方天画戟'],
  armor: ['兽皮衣', '藤甲', '彩陶纹皮甲', '玉片甲', '铜甲', '青铜铠', '商代皮胄', '周代甲胄', '铁甲', '汉代鱼鳞甲', '明光铠'],
  trinket: ['骨坠', '陶铃', '鱼纹玉佩', '玉猪龙佩', '圭表坠', '绿松石坠', '甲骨符', '何尊纹佩', '和氏璧', '金印', '传国玉玺'],
};
const ORANGE_NAMES = { weapon: '轩辕剑', armor: '蚩尤战甲', trinket: '传国玉玺' };
const DECISION_POOL = [
  { key: 'soldierOrFood', title: '增兵还是囤粮', desc: '族人请命：今夜防线吃紧，粮仓也不宽裕。', options: [
    { label: '增兵', desc: '士兵+3，人心-3', apply: () => { W.jobs.soldier += 3; W.morale -= 3; trimJobs(); } },
    { label: '囤粮', desc: '粟米+20 野果+15', apply: () => { addStock({ millet: 20, fruit: 15 }); } }] },
  { key: 'marketOrSelf', title: '开市贸易还是自产', desc: '游商路过，愿意高价收陶器。', options: [
    { label: '开市贸易', desc: '陶器-5，贝壳+30(铜钱时代+30铜钱)', apply: () => { if (spend({ pottery: 5 })) addStock({ [currency()]: 30 }); else addStock({ shell: 10 }); } },
    { label: '自产自足', desc: '木头+25 石头+15', apply: () => addStock({ wood: 25, stone: 15 }) }] },
  { key: 'feast', title: '篝火夜宴', desc: '猎手满载而归，要不要开宴？', options: [
    { label: '开宴', desc: '肉类-8，人心+12', apply: () => { eatFood(8); W.morale += 12; } },
    { label: '存粮', desc: '人心-2，野果+10', apply: () => { W.morale -= 2; addStock({ fruit: 10 }); } }] },
  { key: 'wanderers', title: '流民来投', desc: '一队流民请求加入部落。', options: [
    { label: '接纳', desc: '人口+3，粮食-6', apply: () => { W.pop += 3; eatFood(6); syncVillagers(); } },
    { label: '婉拒', desc: '得贝壳+10', apply: () => addStock({ shell: 10 }) }] },
  { key: 'jadeOffering', title: '献玉祭祖', desc: '祭司建议献玉祈福。', options: [
    { label: '献玉', desc: '玉-1(无玉则陶器-5)，人心+10，核心修复10%', apply: () => { if (!spend({ jade: 1 })) spend({ pottery: 5 }); W.morale += 10; W.coreHp = Math.min(coreMax(), W.coreHp + coreMax() * 0.1); } },
    { label: '留玉', desc: '人心-3', apply: () => { W.morale -= 3; } }] },
  { key: 'huntParty', title: '组织围猎', desc: '探子报附近有兽群。', options: [
    { label: '围猎', desc: '鹿肉+12 兽皮+3', apply: () => addStock({ meat: 12, hide: 3 }) },
    { label: '休整', desc: '人心+6', apply: () => { W.morale += 6; } }] },
  { key: 'seedTrade', title: '换种子', desc: '邻村愿以陶换种。', options: [
    { label: '换种', desc: '陶器-3，粟种+8 小麦种+5 果种+5', apply: () => { spend({ pottery: 3 }); addStock({ milletSeed: 8, wheatSeed: 5, fruitSeed: 5 }); } },
    { label: '不换', desc: '陶器+3', apply: () => addStock({ pottery: 3 }) }] },
  { key: 'wallRepair', title: '修缮防线', desc: '工匠请命修墙。', options: [
    { label: '修缮', desc: '木头-10 石头-10，全部建筑修复30%', apply: () => { spend({ wood: 10, stone: 10 }); for (const b of buildings) b.hp = Math.min(b.maxHp, b.hp + b.maxHp * 0.3); } },
    { label: '省料', desc: '木头+10', apply: () => addStock({ wood: 10 }) }] },
  { key: 'brew', title: '酿酒待客', desc: '粟米有余，可酿酒。', options: [
    { label: '酿酒', desc: '粟米-9，酒+3', apply: () => { spend({ millet: 9 }); addStock({ wine: 3 }); } },
    { label: '留粮', desc: '粟米+5', apply: () => addStock({ millet: 5 }) }] },
  { key: 'train', title: '练兵', desc: '士兵请求加练。', options: [
    { label: '加练', desc: '今夜士兵伤害+30%，人心-2', apply: () => { W.trainT = DAY_SEC; W.morale -= 2; } },
    { label: '轮休', desc: '人心+5', apply: () => { W.morale += 5; } }] },
];

/* ================= 工具 ================= */
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const r1 = v => Math.round(v * 10) / 10;
const dist = (a, b) => Math.hypot(a.x - b.x, a.z - b.z);
const distXZ = (x, z, b) => Math.hypot(x - b.x, z - b.z);
const rand = (a, b) => a + Math.random() * (b - a);
const pick = arr => arr[Math.floor(Math.random() * arr.length)];
function mulberry32(seed) { return function () { seed |= 0; seed = seed + 0x6D2B79F5 | 0; let t = Math.imul(seed ^ seed >>> 15, 1 | seed); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; }; }
function dirName(dx, dz) { const a = Math.atan2(dz, dx); return r1(a); }

/* ================= 数据库（兼容旧表结构） ================= */
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
fs.mkdirSync(DATA_DIR, { recursive: true });
const db = new Database(path.join(DATA_DIR, 'tribe.db'));
db.pragma('journal_mode = WAL');
const PLAYER_RES_COLS = ['wood', 'stone', 'meat', 'bone', 'boarMeat', 'fishMeat', 'birdMeat', 'dogMeat', 'pottery', 'millet', 'wheat', 'jade', 'fruit', 'egg', 'hide', 'salt', 'iron', 'copper', 'gold', 'horse', 'silk', 'wine', 'jadeWare', 'weapon', 'armor', 'shell', 'coin', 'milletSeed', 'wheatSeed', 'fruitSeed'];
db.exec(`CREATE TABLE IF NOT EXISTS players(
  token TEXT PRIMARY KEY, name TEXT, wood INT, stone INT, meat INT, bone INT,
  hp REAL, kills INT, builds INT, nights INT, updated INT, boarMeat INT DEFAULT 0, fishMeat INT DEFAULT 0, birdMeat INT DEFAULT 0, dogMeat INT DEFAULT 0, pottery INT DEFAULT 0, millet INT DEFAULT 0, wheat INT DEFAULT 0, jade INT DEFAULT 0, fruit INT DEFAULT 0, egg INT DEFAULT 0, hide INT DEFAULT 0, salt INT DEFAULT 0, iron INT DEFAULT 0, copper INT DEFAULT 0, gold INT DEFAULT 0, horse INT DEFAULT 0, silk INT DEFAULT 0, wine INT DEFAULT 0, jadeWare INT DEFAULT 0, weapon INT DEFAULT 0, armor INT DEFAULT 0, shell INT DEFAULT 0, coin INT DEFAULT 0, milletSeed INT DEFAULT 0, wheatSeed INT DEFAULT 0, fruitSeed INT DEFAULT 0, artifacts TEXT DEFAULT '[]', title TEXT DEFAULT '', equip TEXT DEFAULT '{}', bag TEXT DEFAULT '[]', pinHash TEXT DEFAULT '', x REAL DEFAULT 0, z REAL DEFAULT 0, first_ip TEXT DEFAULT '', last_ip TEXT DEFAULT '', phone TEXT DEFAULT '');
CREATE TABLE IF NOT EXISTS buildings(
  id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, x REAL, z REAL, hp REAL, owner TEXT, bstate TEXT DEFAULT '', crop TEXT DEFAULT 'millet', btimer REAL DEFAULT 0, rot REAL DEFAULT 0);
CREATE TABLE IF NOT EXISTS world(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS livestock(
  id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT, x REAL, z REAL, hp REAL, owner TEXT,
  prodT REAL, fedT REAL, young INT DEFAULT 0);`);
function migrate(table, cols) {
  const have = new Set(db.prepare(`PRAGMA table_info(${table})`).all().map(c => c.name));
  for (const [name, type] of Object.entries(cols)) if (!have.has(name)) db.exec(`ALTER TABLE ${table} ADD COLUMN ${name} ${type}`);
}
migrate('players', { artifacts: "TEXT DEFAULT '[]'", title: "TEXT DEFAULT ''", equip: "TEXT DEFAULT '{}'", bag: "TEXT DEFAULT '[]'", pinHash: "TEXT DEFAULT ''", x: 'REAL DEFAULT 0', z: 'REAL DEFAULT 0', first_ip: "TEXT DEFAULT ''", last_ip: "TEXT DEFAULT ''", phone: "TEXT DEFAULT ''", role: "TEXT DEFAULT ''", soldiers: 'INT DEFAULT 0' });
for (const c of PLAYER_RES_COLS) migrate('players', { [c]: 'INT DEFAULT 0' });
migrate('buildings', { rot: 'REAL DEFAULT 0', bstate: "TEXT DEFAULT ''", crop: "TEXT DEFAULT 'millet'", btimer: 'REAL DEFAULT 0' });
migrate('livestock', { prodT: 'REAL DEFAULT 0', fedT: 'REAL DEFAULT 0', young: 'INT DEFAULT 0' });

const worldGet = db.prepare('SELECT v FROM world WHERE k=?');
const worldSet = db.prepare('INSERT INTO world(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v');
function loadJSON(k, dflt) { const row = worldGet.get(k); if (!row) return dflt; try { return JSON.parse(row.v); } catch { return dflt; } }

/* ================= 世界状态 ================= */
function defaultStock() {
  const s = {}; for (const k of RES_KEYS) s[k] = 0;
  Object.assign(s, { wood: 30, stone: 15, meat: 20, fruit: 10, hide: 3, bone: 4, shell: 5, milletSeed: 5, wheatSeed: 2, fruitSeed: 2 });
  return s;
}
const W = {
  day: loadJSON('day', 1), era: clamp(loadJSON('era', 0), 0, 10),
  nightsInEra: loadJSON('nightsInEra', 0), best: loadJSON('best', 0), bestEra: loadJSON('bestEra', 0),
  techs: new Set(loadJSON('techs', [])), site: loadJSON('site', null),
  defense: loadJSON('defense', 'core'), boomDone: new Set(loadJSON('boomDone', [])),
  boomPending: loadJSON('boomPending', null), boostT: loadJSON('boostT', 0),
  stock: Object.assign(defaultStock(), loadJSON('stock', {})),
  marketDrift: loadJSON('marketDrift', {}),
  phase: 'day', phaseT: DAY_SEC, coreHp: ERAS[0].coreHp, trainT: 0,
  rally: { on: false, task: null, x: 0, z: 0, r: 0 },
  decisions: [], caravan: null, caravanT: rand(240, 420), mammothT: 240,
  pop: 10, morale: 70,
  jobs: { hunter: 2, gatherer: 2, logger: 2, quarryman: 1, reclaimer: 0, farmer: 0, herder: 0, craftsman: 0, soldier: 2 },
  chiefToken: loadJSON('chiefToken', null),   // 村长 token（world KV）；null=还没村长，首个加入村子的人成为村长
};
{
  const p = loadJSON('pop', null);
  if (p) { W.pop = Math.max(1, p.count | 0); W.morale = clamp(p.morale ?? 70, 0, 100); Object.assign(W.jobs, p.jobs || {}); }
  const s2 = loadJSON('state2', null);
  if (s2) { W.phase = s2.phase === 'night' ? 'night' : 'day'; W.phaseT = clamp(s2.phaseT || DAY_SEC, 1, Math.max(DAY_SEC, NIGHT_SEC)); W.coreHp = s2.coreHp || ERAS[W.era].coreHp; W.caravanT = s2.caravanT || W.caravanT; W.mammothT = s2.mammothT || 240; }
  if (!SITES[W.site]) W.site = null;
  if (!['core', 'line', 'sortie'].includes(W.defense)) W.defense = 'core';
  for (const k of RES_KEYS) W.stock[k] = Math.max(0, Math.floor(W.stock[k] || 0));
}
/* 村长对账：chiefToken 为准；无 KV 但库里有 chief 则认领；KV 指向不存在的玩家则清空（等首个加入村子的人继任） */
function persistChiefToken() { worldSet.run('chiefToken', JSON.stringify(W.chiefToken || null)); }
{
  if (W.chiefToken && !db.prepare('SELECT token FROM players WHERE token=?').get(W.chiefToken)) W.chiefToken = null;
  if (!W.chiefToken) {
    const row = db.prepare("SELECT token FROM players WHERE role='chief' ORDER BY updated DESC").get();
    if (row) W.chiefToken = row.token;
  }
  if (W.chiefToken) {
    db.prepare("UPDATE players SET role='chief', soldiers=0 WHERE token=?").run(W.chiefToken);
    db.prepare("UPDATE players SET role='member' WHERE role='chief' AND token<>?").run(W.chiefToken);
  }
  persistChiefToken();
}
let modsCache = null;
function mods() {
  if (modsCache) return modsCache;
  const fx = {};
  for (const id of W.techs) { const t = TECHS[id]; if (!t) continue; for (const [k, v] of Object.entries(t.fx)) fx[k] = (fx[k] || 0) + v; }
  modsCache = {
    fx,
    dmg: 1 + (fx.dmg || 0), yield: (1 + (fx.yield || 0)) * (W.boostT > 0 ? 2 : 1),
    farm: (1 + (fx.farm || 0)) * (W.site === 'river' ? 1.5 : 1),
    livestock: (1 + (fx.livestock || 0)) * (W.site === 'plain' ? 1.5 : 1),
    housing: fx.housing || 0, hpAdd: fx.hp || 0, moraleAdd: fx.morale || 0,
    coreHpAdd: fx.coreHp || 0, wallHp: 1 + (fx.wallHp || 0),
    towerRange: 9.5 + (fx.towerRange || 0), towerDmg: 15 * (1 + (fx.towerDmg || 0)),
    speed: 1 + (fx.speed || 0), trade: 1 + (fx.trade || 0), craft: 1 + (fx.craft || 0),
    nightlyCoin: fx.nightlyCoin || 0, seed: 1 + (fx.seed || 0), archer: 1 + (fx.archer || 0),
  };
  return modsCache;
}
const invalidateMods = () => { modsCache = null; };
const coreMax = () => ERAS[W.era].coreHp + mods().coreHpAdd;
const popCap = () => 12 + buildings.filter(b => b.kind === 'house').length * 8 + mods().housing;
const foodTotal = () => FOOD_KEYS.reduce((s, k) => s + W.stock[k], 0);
const currency = () => (W.era >= 7 ? 'coin' : 'shell'); // 贝币→铜钱（周起）
function addStock(obj, mul = 1) { for (const [k, v] of Object.entries(obj)) if (k in W.stock) W.stock[k] = Math.max(0, W.stock[k] + Math.round(v * mul)); }
function canAfford(cost) { return Object.entries(cost).every(([k, v]) => W.stock[k] >= v); }
function spend(cost) { if (!canAfford(cost)) return false; for (const [k, v] of Object.entries(cost)) W.stock[k] -= v; return true; }
function costText(cost) { return Object.entries(cost).map(([k, v]) => `${RES[k][0]}×${v}`).join(' '); }
function eatFood(n) { let left = n; for (const k of FOOD_KEYS) { const take = Math.min(left, W.stock[k]); W.stock[k] -= take; left -= take; if (left <= 0) break; } return n - left; }
function trimJobs() {
  let sum = Object.values(W.jobs).reduce((a, b) => a + b, 0);
  for (const k of ['hunter', 'craftsman', 'herder', 'reclaimer', 'farmer', 'gatherer', 'logger', 'quarryman', 'soldier']) {
    while (sum > W.pop && W.jobs[k] > 0) { W.jobs[k]--; sum--; }
  }
}

/* ================= 资源点（确定性生成） ================= */
const NODE_DEFS = {
  tree: { hp: 60, n: 95, rMin: 13, rMax: 58 }, rock: { hp: 80, n: 42, rMin: 13, rMax: 58 },
  bush: { hp: 40, n: 36, rMin: 12, rMax: 52 }, copper: { hp: 100, n: 12, rMin: 24, rMax: 58 },
  iron: { hp: 110, n: 10, rMin: 30, rMax: 58 }, jade: { hp: 100, n: 8, rMin: 28, rMax: 58 },
  salt: { hp: 80, n: 6, rMin: 20, rMax: 55 },
};
const nodes = [];
{
  const rng = mulberry32(20261223); let id = 1;
  for (const [kind, d] of Object.entries(NODE_DEFS)) {
    for (let i = 0; i < d.n; i++) {
      let x = 0, z = 0, tries = 0;
      do { const a = rng() * Math.PI * 2, r = d.rMin + rng() * (d.rMax - d.rMin); x = Math.cos(a) * r; z = Math.sin(a) * r; tries++; }
      while (tries < 20 && nodes.some(n => Math.hypot(n.x - x, n.z - z) < 2.2));
      nodes.push({ id: id++, kind, x: r1(x), z: r1(z), hp: d.hp, maxHp: d.hp, respawnT: 0 });
    }
  }
}
const nodeById = id => nodes.find(n => n.id === id);

/* ================= 实体 ================= */
let nextId = 1;
const players = new Map();      // ws -> player
const villagers = [];           // {id,job,x,z,dir,hp,maxHp,act,target,cd,think,sleepT,slept,rested,weapon}
const animals = [];             // 野生动物
const beasts = [];              // 夜袭敌潮
const drops = [];               // 爆装
let buildings = db.prepare('SELECT * FROM buildings').all().map(b => ({
  id: b.id, kind: b.kind, x: b.x, z: b.z, hp: b.hp, maxHp: (BUILDS[b.kind] || {}).hp || 100,
  owner: b.owner || '', rot: b.rot || 0, bstate: b.bstate || '', crop: b.crop || 'millet', btimer: b.btimer || 0, cd: 0,
})).filter(b => BUILDS[b.kind]);
let livestock = db.prepare('SELECT * FROM livestock').all().map(l => ({
  id: l.id, kind: l.kind, x: l.x, z: l.z, hp: l.hp || 50, owner: l.owner || '',
  prodT: l.prodT || 0, fedT: l.fedT || 0, young: l.young || 0, dir: 0, cd: 0, wanderT: rand(0, 3), tx: l.x, tz: l.z,
}));
const onlineCount = () => players.size;

/* ================= 村子权限 =================
 * chief 村长 > vice 副村长（不限人数，可带分配的兵）> member 成员 > guest 独立玩家
 * 建造/集合/分工/研究/布防/选址/决策/科技爆炸/交易需 vice 以上；吃仓库食物/采集需 member 以上。
 * 对外只暴露 uid（players.rowid），绝不把 token 发给其他客户端。 */
const ROLE_RANK = { guest: 0, member: 1, vice: 2, chief: 3 };
const ROLE_NAMES = { chief: '村长', vice: '副村长', member: '成员', guest: '独立玩家' };
const rankOf = p => ROLE_RANK[p && p.role] ?? 0;
function requireRole(p, minRank, action) {
  if (rankOf(p) >= minRank) return true;
  const need = minRank >= 2 ? '副村长以上' : '村子成员以上';
  const hint = rankOf(p) === 0 ? '先在「村子」面板加入村子' : minRank >= 2 ? '请村长任命你为副村长' : '';
  gain(p, `权限不足：${action}需要${need}（你现在是${ROLE_NAMES[p.role] || '独立玩家'}）${hint ? '，' + hint : ''}`, true);
  return false;
}
function onlineByToken(token) { for (const p of players.values()) if (p.token === token) return p; return null; }
function villageRows() {
  const rows = db.prepare("SELECT rowid AS uid, token, name, role, soldiers, kills, title FROM players WHERE role IN ('chief','vice','member','guest')").all();
  return rows.map(r => {
    const on = onlineByToken(r.token);
    return { uid: r.uid, id: on ? on.id : null, name: r.name, role: r.role, online: !!on,
      soldiers: r.role === 'vice' ? Math.max(0, r.soldiers | 0) : 0, kills: r.kills | 0, title: r.title || '' };
  }).sort((a, b) => (ROLE_RANK[b.role] - ROLE_RANK[a.role]) || (b.online - a.online) || String(a.name).localeCompare(String(b.name), 'zh'));
}
function assignedSoldiersTotal(exceptUid = null) {
  const row = db.prepare("SELECT COALESCE(SUM(soldiers),0) AS s FROM players WHERE role='vice' AND rowid<>?").get(exceptUid ?? -1);
  return Math.max(0, row.s | 0);
}
/* 士兵总数变少（改工种/自动分工）时，把超额分配从后往前收回，保证合计不超 */
function trimAllocations() {
  let excess = assignedSoldiersTotal() - W.jobs.soldier;
  if (excess <= 0) return;
  const vices = db.prepare("SELECT rowid AS uid, token, soldiers FROM players WHERE role='vice' AND soldiers>0 ORDER BY rowid DESC").all();
  for (const v of vices) {
    if (excess <= 0) break;
    const cut = Math.min(excess, v.soldiers | 0), left = (v.soldiers | 0) - cut;
    db.prepare('UPDATE players SET soldiers=? WHERE token=?').run(left, v.token);
    const on = onlineByToken(v.token); if (on) on.soldiers = left;
    excess -= cut;
  }
}
/* 按各在线副村长的分配数，把士兵村民编给他们（commanderToken）；副村长离线则士兵回正常岗位 */
function assignCommanders() {
  trimAllocations();
  const queue = [];
  const vices = [...players.values()].filter(p => p.role === 'vice' && p.soldiers > 0)
    .sort((a, b) => (a.uid || 0) - (b.uid || 0));
  const seen = new Set();
  for (const p of vices) {
    if (seen.has(p.token)) continue; seen.add(p.token);
    for (let i = 0; i < p.soldiers; i++) queue.push({ token: p.token, uid: p.uid, idx: i, count: p.soldiers });
  }
  let qi = 0;
  for (const v of villagers) {
    if (v.job === 'soldier' && qi < queue.length) {
      const q = queue[qi++];
      if (v.commanderToken !== q.token) v.target = null;
      v.commanderToken = q.token; v.commanderUid = q.uid; v.commanderIdx = q.idx; v.commanderCount = q.count;
    } else {
      if (v.commanderToken) v.target = null;
      v.commanderToken = null; v.commanderUid = null; v.commanderIdx = 0; v.commanderCount = 0;
    }
  }
}
function commanderOf(v) {
  if (!v.commanderToken) return null;
  const p = onlineByToken(v.commanderToken);
  return p && p.role === 'vice' ? p : null;
}
function setRoleRow(token, role, soldiers) {
  db.prepare('UPDATE players SET role=?, soldiers=? WHERE token=?').run(role, Math.max(0, soldiers | 0), token);
  const on = onlineByToken(token);
  if (on) { on.role = role; on.soldiers = Math.max(0, soldiers | 0); }
  return on;
}
function joinVillage(p) {
  if (rankOf(p) >= 1) { gain(p, `你已经是村子的${ROLE_NAMES[p.role]}了`); return; }
  if (!W.chiefToken) {
    W.chiefToken = p.token; persistChiefToken();
    setRoleRow(p.token, 'chief', 0);
    announce(`👑 ${p.name} 成为村长！可在「村子」面板任命副村长、分配士兵`);
    gain(p, '👑 你是第一个加入村子的人，成为村长！');
  } else {
    setRoleRow(p.token, 'member', 0);
    announce(`🏘️ ${p.name} 加入了村子`);
    gain(p, '🏘️ 已加入村子，现在是成员（可采集、吃仓库食物；建造等需村长任命副村长）');
  }
  syncVillagers(); saveWorld();
}
/* 村长操作：任命/撤销副村长（不限人数）、分兵、踢人、转让村长；目标用 uid（或名字） */
function handleVillage(p, msg) {
  const action = String(msg.action || '');
  if (action === 'join') { joinVillage(p); return; }
  if (p.role !== 'chief') { gain(p, '权限不足：只有村长能任命副村长、分配士兵、踢人和转让村长', true); return; }
  let row = null;
  const uid = msg.uid ?? msg.targetUid ?? msg.id;
  if (uid != null) row = db.prepare('SELECT rowid AS uid, * FROM players WHERE rowid=?').get(uid | 0);
  if (!row && msg.name) row = db.prepare('SELECT rowid AS uid, * FROM players WHERE name=? ORDER BY updated DESC').get(String(msg.name));
  if (!row) { gain(p, '找不到这个玩家', true); return; }
  const targetOn = onlineByToken(row.token);
  if (action === 'appoint') {
    if (row.token === p.token) { gain(p, '你已经是村长了', true); return; }
    if (row.role === 'vice') { gain(p, `${row.name} 已经是副村长了`); return; }
    if (row.role !== 'member') { gain(p, `${row.name} 还没加入村子（独立玩家），先让他加入村子再任命`, true); return; }
    setRoleRow(row.token, 'vice', 0);
    announce(`⭐ ${p.name} 任命 ${row.name} 为副村长（可建造、集合、带兵打猎）`);
    if (targetOn) gain(targetOn, '⭐ 你被村长任命为副村长！可建造/集合/分工，村长分配士兵后可带兵打猎');
  } else if (action === 'revoke') {
    if (row.role !== 'vice') { gain(p, `${row.name} 不是副村长`, true); return; }
    setRoleRow(row.token, 'member', 0);
    announce(`⭐ ${row.name} 的副村长被撤销，分配的士兵已收回`);
    if (targetOn) gain(targetOn, '你的副村长职位已被村长撤销，士兵已收回');
  } else if (action === 'assign') {
    if (row.role !== 'vice') { gain(p, `只能给副村长分配士兵，${row.name} 现在是${ROLE_NAMES[row.role] || '独立玩家'}`, true); return; }
    const n = Math.floor(Number(msg.soldiers));
    if (!Number.isFinite(n) || n < 0 || n > W.jobs.soldier) { gain(p, `分配士兵数要在 0~${W.jobs.soldier} 之间（士兵总数 ${W.jobs.soldier}）`, true); return; }
    const others = assignedSoldiersTotal(row.uid);
    if (others + n > W.jobs.soldier) { gain(p, `士兵不够分：总数 ${W.jobs.soldier}，其他副村长已占 ${others}，${row.name} 最多再分 ${W.jobs.soldier - others}`, true); return; }
    setRoleRow(row.token, 'vice', n);
    gain(p, `已给副村长 ${row.name} 分配 ${n} 名士兵（合计 ${others + n}/${W.jobs.soldier}）`);
    if (targetOn) gain(targetOn, `⚔️ 村长给你分配了 ${n} 名士兵，他们会跟随你、跟你打同一个目标`);
    announce(`⚔️ 副村长 ${row.name} 领兵 ${n} 人`);
  } else if (action === 'kick') {
    if (row.token === p.token) { gain(p, '不能踢自己（转让村长请用「转让」）', true); return; }
    if (row.role === 'guest' || !row.role) { gain(p, `${row.name} 不在村子里`, true); return; }
    setRoleRow(row.token, 'guest', 0);
    announce(`🚪 ${row.name} 被村长请出村子，成为独立玩家`);
    if (targetOn) gain(targetOn, '🚪 你已被村长请出村子，成为独立玩家（可在「村子」面板重新加入）', true);
  } else if (action === 'transfer') {
    if (row.token === p.token) { gain(p, '你已经是村长了', true); return; }
    if (row.role !== 'member' && row.role !== 'vice') { gain(p, `${row.name} 还没加入村子，不能转让村长`, true); return; }
    setRoleRow(row.token, 'chief', 0);
    W.chiefToken = row.token; persistChiefToken();
    setRoleRow(p.token, 'vice', 0);
    announce(`👑 村长转让：${row.name} 成为新村长，${p.name} 退为副村长`);
    gain(p, `👑 已把村长转让给 ${row.name}，你现在是副村长`);
    if (targetOn) gain(targetOn, '👑 你成为新村长！可在「村子」面板任命副村长、分配士兵');
  } else { gain(p, `未知村子操作 ${action}`, true); return; }
  syncVillagers(); saveWorld();
}

function spawnVillager(job) {
  const a = rand(0, Math.PI * 2), r = rand(2.5, 5);
  const v = { id: nextId++, job, x: Math.cos(a) * r, z: Math.sin(a) * r, dir: 0, hp: 60 + mods().hpAdd, maxHp: 60 + mods().hpAdd,
    act: 'idle', target: null, tx: 0, tz: 0, cd: rand(0, 0.5), think: rand(0, 0.5), slept: 0, rested: false, weapon: 'spear', craftT: rand(5, 15), homeA: a,
    commanderToken: null, commanderUid: null, commanderIdx: 0, commanderCount: 0 };
  villagers.push(v); return v;
}
function syncVillagers() {
  trimJobs();
  const want = Math.min(W.pop, MAX_VILLAGERS);
  while (villagers.length < want) spawnVillager('idle');
  while (villagers.length > want) villagers.pop();
  // 按工种配额分配（超出渲染上限的工种人数按比例截断）
  const seq = [];
  for (const j of Object.keys(JOBS)) for (let i = 0; i < W.jobs[j] && seq.length < want; i++) seq.push(j);
  while (seq.length < want) seq.push('idle');
  let soldierIdx = 0;
  villagers.forEach((v, i) => {
    if (v.job !== seq[i]) { v.job = seq[i]; v.target = null; }
    if (v.job === 'soldier') v.weapon = (soldierIdx++ % 2 === 0) ? 'archer' : 'spear'; // 一半弓一半矛
  });
  assignCommanders(); // 副村长带兵：按分配数编队（离线副村长的兵回正常岗位）
}
function spawnAnimal(kind, x, z) {
  const d = ANIMALS[kind];
  const a = { id: nextId++, kind, x, z, dir: rand(0, 6.28), hp: d.hp, maxHp: d.hp, tx: x, tz: z, wanderT: rand(1, 4), cd: 0, aggro: null, aggroT: 0, stunT: 0 };
  animals.push(a); return a;
}
function maintainAnimals() {
  const want = { deer: 5, boar: 4, wolf: 3, chicken: 4 };
  for (const [kind, n] of Object.entries(want)) {
    let have = animals.filter(a => a.kind === kind).length;
    while (have < n) { const a = rand(0, Math.PI * 2), r = rand(20, 52); spawnAnimal(kind, Math.cos(a) * r, Math.sin(a) * r); have++; }
  }
}
syncVillagers(); maintainAnimals();
if (W.coreHp > coreMax()) W.coreHp = coreMax();
if (W.coreHp <= 0) W.coreHp = coreMax() * 0.6;

/* ================= 存档 ================= */
const saveBuildingStmt = db.prepare('INSERT INTO buildings(id,kind,x,z,hp,owner,bstate,crop,btimer,rot) VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET hp=excluded.hp,bstate=excluded.bstate,crop=excluded.crop,btimer=excluded.btimer,rot=excluded.rot');
function saveWorld() {
  const tx = db.transaction(() => {
    worldSet.run('day', JSON.stringify(W.day)); worldSet.run('era', JSON.stringify(W.era));
    worldSet.run('nightsInEra', JSON.stringify(W.nightsInEra)); worldSet.run('best', JSON.stringify(W.best));
    worldSet.run('bestEra', JSON.stringify(W.bestEra)); worldSet.run('techs', JSON.stringify([...W.techs]));
    worldSet.run('site', JSON.stringify(W.site)); worldSet.run('defense', JSON.stringify(W.defense));
    worldSet.run('boomDone', JSON.stringify([...W.boomDone])); worldSet.run('boomPending', JSON.stringify(W.boomPending));
    worldSet.run('boostT', JSON.stringify(Math.round(W.boostT))); worldSet.run('stock', JSON.stringify(W.stock));
    worldSet.run('chiefToken', JSON.stringify(W.chiefToken || null));
    worldSet.run('marketDrift', JSON.stringify(W.marketDrift));
    worldSet.run('pop', JSON.stringify({ count: W.pop, morale: Math.round(W.morale), jobs: W.jobs, soldierMix: { archer: Math.ceil(W.jobs.soldier / 2), spear: Math.floor(W.jobs.soldier / 2) } }));
    worldSet.run('state2', JSON.stringify({ phase: W.phase, phaseT: Math.round(W.phaseT), coreHp: Math.round(W.coreHp), caravanT: Math.round(W.caravanT), mammothT: Math.round(W.mammothT) }));
    for (const b of buildings) saveBuildingStmt.run(b.id, b.kind, b.x, b.z, Math.round(b.hp), b.owner, b.bstate, b.crop, Math.round(b.btimer), b.rot);
    db.prepare('DELETE FROM livestock').run();
    const ins = db.prepare('INSERT INTO livestock(id,kind,x,z,hp,owner,prodT,fedT,young) VALUES(?,?,?,?,?,?,?,?,?)');
    for (const l of livestock) ins.run(l.id > 0 && l.id < 1e9 ? l.id : null, l.kind, r1(l.x), r1(l.z), Math.round(l.hp), l.owner, Math.round(l.prodT), Math.round(l.fedT), l.young);
  });
  try { tx(); } catch (e) { console.error('saveWorld', e.message); }
}
function savePlayer(p) {
  if (!p || !p.token) return;
  const cols = ['token', 'name', 'hp', 'kills', 'builds', 'nights', 'updated', 'artifacts', 'title', 'equip', 'bag', 'x', 'z', 'first_ip', 'last_ip'];
  const vals = [p.token, p.name, Math.round(p.hp), p.kills, p.builds, p.nights, Date.now(), JSON.stringify(p.artifacts), p.title, JSON.stringify(p.equip), JSON.stringify(p.bag.slice(-30)), r1(p.x), r1(p.z), p.firstIp, p.ip];
  // 资源列镜像公有仓库（兼容旧表，数值以 world.stock 为准）
  for (const c of PLAYER_RES_COLS) { cols.push(c); vals.push(W.stock[c] || 0); }
  const sql = `INSERT INTO players(${cols.join(',')}) VALUES(${cols.map(() => '?').join(',')}) ON CONFLICT(token) DO UPDATE SET ${cols.slice(1).map(c => `${c}=excluded.${c}`).join(',')}`;
  try { db.prepare(sql).run(...vals); } catch (e) { console.error('savePlayer', e.message); }
}

/* ================= 广播 ================= */
function send(ws, obj) { if (ws && ws.readyState === 1) { try { ws.send(JSON.stringify(obj)); } catch {} } }
function broadcast(obj) { const s = JSON.stringify(obj); for (const ws of players.keys()) if (ws.readyState === 1) { try { ws.send(s); } catch {} } }
const announce = text => broadcast({ t: 'announce', text });
const fx = (kind, x, z, extra = {}) => broadcast({ t: 'fx', kind, x: r1(x), z: r1(z), ...extra });
function gain(p, text, err = false) { if (p) send(p.ws, { t: 'gain', text, err }); }

/* ================= 装备 / 文物 / 称号 ================= */
function equipStats(p) {
  const s = { atk: 0, hp: 0, speed: 0, tower: 0, yield: 0 };
  for (const slot of ['weapon', 'armor', 'trinket']) { const e = p.equip[slot]; if (e) for (const k of Object.keys(s)) s[k] += e.stats[k] || 0; }
  return s;
}
function rollDrop(x, z, byPlayer) {
  let roll = Math.random() * 100, rarity = 0;
  for (let i = 0; i < RARITIES.length; i++) { if (roll < RARITIES[i][1]) { rarity = i; break; } roll -= RARITIES[i][1]; rarity = i; }
  const slot = pick(['weapon', 'armor', 'trinket']);
  const mul = [1, 1.6, 2.4, 3.6, 5.5][rarity];
  const name = rarity === 4 ? ORANGE_NAMES[slot] : EQUIP_NAMES[slot][W.era];
  const stats = { atk: 0, hp: 0, speed: 0, tower: 0, yield: 0 };
  if (slot === 'weapon') stats.atk = Math.round(4 * mul + W.era);
  if (slot === 'armor') stats.hp = Math.round(15 * mul + W.era * 2);
  if (slot === 'trinket') { stats.yield = Math.round(2 * mul); stats.tower = Math.round(2 * mul); }
  if (rarity >= 2) stats.speed = Math.round(mul);
  if (rarity >= 3 && slot !== 'weapon') stats.atk = Math.round(2 * mul);
  const d = { id: nextId++, x: r1(x), z: r1(z), rarity, slot, name, stats, t: 300 };
  drops.push(d);
  announce(`✨ 爆装！【${RARITIES[rarity][0]}】${name} 掉落在战场上${byPlayer ? `（${byPlayer.name} 击杀）` : ''}`);
  fx('drop', x, z, { rarity });
  return d;
}
const equipScore = e => e ? (e.stats.atk * 3 + e.stats.hp + e.stats.speed * 4 + e.stats.tower * 2 + e.stats.yield * 2 + e.rarity * 10) : -1;
function recomputeTitle(p) {
  let title = '';
  for (let era = 0; era <= 10; era++) {
    const set = ARTIFACTS.filter(a => a.era === era);
    if (set.length && set.every(a => p.artifacts.includes(a.id))) title = ERAS[era].title;
  }
  p.title = title;
}
function maybeArtifact(p, chance) {
  if (!p || Math.random() > chance) return;
  const pool = ARTIFACTS.filter(a => a.era <= W.era && !p.artifacts.includes(a.id));
  if (!pool.length) return;
  const a = pick(pool); p.artifacts.push(a.id); recomputeTitle(p);
  announce(`🏺 ${p.name} 获得文物【${a.name}】（${a.ep}）${p.title ? `，称号：${p.title}` : ''}`);
  savePlayer(p);
}

/* ================= 采集产出 ================= */
function yieldMulFor(actor, kind) {
  let m = mods().yield;
  if (actor && actor.rested) m *= 1.1;                       // 睡好产出+10%
  if (actor && actor.isPlayer) m *= 1 + equipStats(actor).yield / 100;
  if (kind === 'tree' && actor && actor.job === 'logger' && W.site === 'forest') m *= 2;
  if (kind === 'rock' && actor && actor.job === 'quarryman' && W.site === 'mountain') m *= 2;
  return m;
}
function addYield(obj, actor, kind) {
  const m = yieldMulFor(actor, kind), got = {};
  for (const [k, v] of Object.entries(obj)) {
    let n = Math.floor(v * m); if (Math.random() < (v * m - n)) n++;
    if (n > 0) { W.stock[k] += n; got[k] = n; }
  }
  return got;
}
function seedRolls(actor) {
  const m = mods().seed, got = {};
  if (Math.random() < 0.30 * m) got.milletSeed = 1;
  if (Math.random() < 0.15 * m) got.wheatSeed = 1;
  if (Math.random() < 0.25 * m) got.fruitSeed = 1;
  if (Math.random() < 0.12) got.herb = 1;
  addStock(got); return got;
}
function damageNode(node, dmg, actor) {
  if (!node || node.hp <= 0) return false;
  node.hp -= dmg;
  let got = {};
  if (node.kind === 'tree') got = addYield({ wood: 2 }, actor, 'tree');
  else if (node.kind === 'rock') got = addYield({ stone: 2 }, actor, 'rock');
  else if (node.kind === 'bush') { got = addYield({ fruit: 2 }, actor, 'bush'); Object.assign(got, seedRolls(actor)); }
  else if (node.kind === 'copper') got = addYield(W.era >= 4 ? { copper: 2, stone: 1 } : { stone: 2 }, actor, 'rock');
  else if (node.kind === 'iron') got = addYield(W.era >= 7 ? { iron: 2, stone: 1 } : { stone: 2 }, actor, 'rock');
  else if (node.kind === 'jade') got = addYield(W.era >= 3 ? { jade: 1, stone: 1 } : { stone: 2 }, actor, 'rock');
  else if (node.kind === 'salt') got = addYield(W.era >= 2 ? { salt: 2 } : { stone: 1 }, actor, 'rock');
  if (node.hp <= 0) {
    node.hp = 0; node.respawnT = node.kind === 'bush' ? 180 : 240;
    const bonus = { tree: { wood: 4 }, rock: { stone: 4 }, bush: { fruit: 3 }, copper: { copper: 2 }, iron: { iron: 2 }, jade: { jade: 1 }, salt: { salt: 3 } }[node.kind];
    if (node.kind === 'copper' && W.era < 4) bonus.copper = 0, bonus.stone = 3;
    if (node.kind === 'iron' && W.era < 7) bonus.iron = 0, bonus.stone = 3;
    if (node.kind === 'jade' && W.era < 3) bonus.jade = 0, bonus.stone = 3;
    Object.assign(got, addYield(bonus, actor, node.kind));
    fx('nodeDown', node.x, node.z, { kind: node.kind });
  }
  broadcast({ t: 'node', id: node.id, hp: Math.max(0, Math.round(node.hp)) });
  if (actor && actor.isPlayer && Object.keys(got).length)
    gain(actor, Object.entries(got).map(([k, v]) => `${RES[k][0]}+${v}`).join(' '));
  return node.hp <= 0;
}

/* ================= 战斗 ================= */
function actorDamage(actor) {
  let base = actor.isPlayer ? 14 : actor.job === 'soldier' ? 11 : actor.job === 'hunter' ? 12 : 6;
  let d = base * mods().dmg;
  if (actor.isPlayer) d += equipStats(actor).atk;
  if (actor.job === 'soldier' && W.trainT > 0) d *= 1.3;
  return d;
}
function counterMul(actor, foe, def) {
  if (!def) return 1;
  if (actor.weapon === 'archer' && def.fast) return 1.5 * mods().archer;  // 弓克快
  if (actor.weapon === 'spear' && def.heavy) return 1.5;                  // 枪克重
  return 1;
}
function killAnimal(a, actor) {
  const d = ANIMALS[a.kind];
  addYield(d.yield, actor, 'hunt');
  if (a.kind === 'mammoth') { announce(`🦣 猛犸象被猎倒！肉+30 骨+10 兽皮入仓`); W.morale = clamp(W.morale + 5, 0, 100); }
  if (actor && actor.isPlayer) { actor.kills++; gain(actor, `猎获${{ deer: '鹿', boar: '野猪', wolf: '狼', chicken: '野鸡', mammoth: '猛犸象' }[a.kind]}`); maybeArtifact(actor, a.kind === 'mammoth' ? 0.6 : 0.03); }
  if (Math.random() < (a.kind === 'mammoth' ? 0.8 : 0.05)) rollDrop(a.x, a.z, actor && actor.isPlayer ? actor : null);
  fx('death', a.x, a.z, { kind: a.kind });
  animals.splice(animals.indexOf(a), 1);
}
function damageAnimal(a, dmg, actor) {
  if (!animals.includes(a)) return;
  a.hp -= dmg; a.aggro = actor; a.aggroT = 8;
  fx('hit', a.x, a.z, {});
  if (a.hp <= 0) killAnimal(a, actor);
}
function killBeast(b, actor) {
  const d = BEASTS[b.kind];
  addYield(d.yield, actor, 'hunt');
  if (actor && actor.isPlayer) { actor.kills++; maybeArtifact(actor, b.kind === 'chief' || b.kind === 'general' ? 0.8 : 0.04); }
  const dropChance = d.drop != null ? d.drop : 0.05;
  if (Math.random() < dropChance) rollDrop(b.x, b.z, actor && actor.isPlayer ? actor : null);
  fx('death', b.x, b.z, { kind: b.kind });
  beasts.splice(beasts.indexOf(b), 1);
  if (W.phase === 'night' && beasts.length === 0) endNight(true);
}
function damageBeast(b, dmg, actor) {
  if (!beasts.includes(b)) return;
  b.hp -= dmg; fx('hit', b.x, b.z, {});
  if (b.hp <= 0) killBeast(b, actor);
}
function hurtPlayer(p, dmg) {
  p.hp -= dmg;
  if (p.hp <= 0) {
    p.hp = p.maxHp; p.x = rand(-2, 2); p.z = rand(3, 5); p.intent = null;
    W.morale = clamp(W.morale - 3, 0, 100);
    gain(p, '你倒下了，被族人拖回篝火边…', true); announce(`💀 ${p.name} 战倒，被拖回核心`);
    fx('playerDown', p.x, p.z, {});
  }
}
function hurtVillager(v, dmg) {
  v.hp -= dmg;
  if (v.hp <= 0) {
    villagers.splice(villagers.indexOf(v), 1);
    W.pop = Math.max(1, W.pop - 1); W.morale = clamp(W.morale - 4, 0, 100);
    announce(`🕯️ 一名族人倒下了，人口 ${W.pop}`);
    syncVillagers();
  }
}
function hurtBuilding(b, dmg) {
  b.hp -= dmg;
  if (b.hp <= 0) {
    buildings = buildings.filter(x => x !== b);
    db.prepare('DELETE FROM buildings WHERE id=?').run(b.id);
    announce(`🏚️ ${BUILDS[b.kind].name} 被摧毁了`);
    fx('buildingDown', b.x, b.z, { kind: b.kind });
  }
}
function hurtCore(dmg) {
  W.coreHp -= dmg;
  if (W.coreHp <= 0) coreFall();
}
function coreFall() {
  const lost = Math.max(1, Math.floor(W.pop * 0.3));
  W.pop = Math.max(5, W.pop - lost);
  W.best = Math.max(W.best, W.nightsInEra);
  if (W.era > 0) W.era--;
  W.nightsInEra = 0; W.boomPending = null;
  W.coreHp = coreMax() * 0.6; W.morale = clamp(W.morale - 25, 0, 100);
  beasts.length = 0; W.phase = 'day'; W.phaseT = DAY_SEC;
  announce(`🔥 核心陷落！人口大损-${lost}，时代回退至【${ERAS[W.era].name}】，建筑保留，重建家园！`);
  syncVillagers(); genDecisions(); saveWorld();
}

/* ================= 时代 / 科技爆炸 / 决策 ================= */
function evolve(reason) {
  if (W.era >= 10) return false;
  W.era++; W.bestEra = Math.max(W.bestEra, W.era); W.nightsInEra = 0;
  W.coreHp = Math.min(coreMax(), W.coreHp + ERAS[W.era].coreHp * 0.4);
  announce(`🌅 时代进化！进入【${ERAS[W.era].name}】（${ERAS[W.era].years}），核心升级为${ERAS[W.era].core}${reason ? '（' + reason + '）' : ''}`);
  fx('evolve', 0, 0, { era: W.era });
  saveWorld(); return true;
}
function checkEra() {
  const req = ERAS[W.era];
  if (W.era < 10 && W.nightsInEra >= req.nights && W.techs.size >= req.tech && W.pop >= req.pop) evolve('守夜/科技/人口达标');
}
function checkBoom() {
  if (W.nightsInEra >= 1 && !W.boomDone.has(W.era) && W.boomPending == null) {
    W.boomPending = W.era;
    announce(`💥 科技爆炸【${ERAS[W.era].boom}】！请选择：🚀飞速跃升下一朝代，或🔥原地爆发（解锁2项科技+全产出翻倍一天）`);
    saveWorld();
  }
}
function applyBoom(choice, p) {
  if (W.boomPending == null) { gain(p, '当前没有科技爆炸抉择', true); return; }
  const era = W.boomPending; W.boomDone.add(era); W.boomPending = null;
  if (choice === 'leap' && W.era < 10) {
    announce(`🚀【${ERAS[era].boom}】飞速跃升！`);
    evolve('科技爆炸·飞速跃升');
  } else {
    const pool = Object.values(TECHS).filter(t => !W.techs.has(t.id) && t.era <= W.era && (!t.pre || W.techs.has(t.pre)))
      .sort((a, b) => a.era - b.era).slice(0, 2);
    for (const t of pool) { W.techs.add(t.id); announce(`🔥 原地爆发解锁科技【${t.name}】`); }
    W.boostT = DAY_SEC; invalidateMods();
    announce(`🔥【${ERAS[era].boom}】原地爆发！全产出翻倍一个游戏日`);
  }
  fx('boom', 0, 0, {}); saveWorld();
}
function genDecisions() {
  const pool = [...DECISION_POOL].sort(() => Math.random() - 0.5).slice(0, 2 + (Math.random() < 0.5 ? 1 : 0));
  W.decisions = pool.map((d, i) => ({ id: `${W.day}-${i}-${d.key}`, key: d.key }));
}
function applyDecision(id, choice, p) {
  const idx = W.decisions.findIndex(d => d.id === id);
  if (idx < 0) { gain(p, '这张决策卡已处理或不存在', true); return; }
  const def = DECISION_POOL.find(d => d.key === W.decisions[idx].key);
  W.decisions.splice(idx, 1);
  const opt = def.options[clamp(choice | 0, 0, def.options.length - 1)];
  opt.apply(); W.morale = clamp(W.morale, 0, 100); syncVillagers();
  announce(`🃏 决策【${def.title}】：${opt.label}（${opt.desc}）`);
  saveWorld();
}
if (!W.decisions.length) genDecisions();

/* ================= 市场 / 商队 ================= */
function priceOf(res) {
  const base = RES[res][1]; if (!base) return 0;
  const drift = W.marketDrift[res] || 1;
  const scarcity = clamp(60 / (30 + W.stock[res]), 0.5, 1.8);   // 库存越少越贵（供需）
  let price = base * drift * scarcity;
  if (W.caravan) price *= 1; // 商队加成在交易时结算
  return Math.max(1, Math.round(price * 10) / 10);
}
function prices() { const o = {}; for (const k of RES_KEYS) if (RES[k][1]) o[k] = priceOf(k); return o; }
function applyTrade(p, res, amt, dir) {
  amt = clamp(Math.floor(Math.abs(amt) || 0), 1, 999);
  if (!RES[res] || !RES[res][1]) { gain(p, '这种物产不可交易', true); return; }
  const cur = currency(), price = priceOf(res);
  if (dir === 'sell') {
    if (W.stock[res] < amt) { gain(p, `${RES[res][0]}不足（有${W.stock[res]}）`, true); return; }
    let total = Math.floor(price * amt * mods().trade * (W.caravan ? 1.2 : 1));
    W.stock[res] -= amt; W.stock[cur] += total;
    gain(p, `卖出${RES[res][0]}×${amt}，得${RES[cur][0]}+${total}${W.caravan ? '（商队高价）' : ''}`);
  } else if (dir === 'buy') {
    let total = Math.ceil(price * amt * (W.caravan ? 0.8 : 1));
    if (W.stock[cur] < total) { gain(p, `${RES[cur][0]}不足（需${total}，有${W.stock[cur]}）`, true); return; }
    W.stock[cur] -= total; W.stock[res] += amt;
    gain(p, `买入${RES[res][0]}×${amt}，花${RES[cur][0]}-${total}${W.caravan ? '（商队优惠）' : ''}`);
  } else { gain(p, '交易方向不对', true); return; }
  saveWorld();
}

/* ================= 夜袭 / 日夜 ================= */
function nightComposition() {
  const era = W.era, online = Math.max(1, onlineCount());
  const count = Math.min(42, 6 + era * 3 + online * 2);
  const kinds = [];
  for (let i = 0; i < count; i++) {
    const r = Math.random();
    if (era === 0) kinds.push(r < 0.6 ? 'wolf' : 'boar');
    else if (era <= 2) kinds.push(r < 0.4 ? 'wolf' : r < 0.75 ? 'boar' : 'raider');
    else if (era <= 4) kinds.push(r < 0.3 ? 'raider' : r < 0.55 ? 'wolf' : r < 0.8 ? 'boar' : 'tribesman');
    else if (era <= 6) kinds.push(r < 0.4 ? 'tribesman' : r < 0.65 ? 'raider' : r < 0.85 ? 'bear' : 'boar');
    else kinds.push(r < 0.45 ? 'tribesman' : r < 0.7 ? 'raider' : r < 0.9 ? 'bear' : 'wolf');
  }
  if (era >= 2) kinds.push('boarKing');
  if (era >= 3) kinds.push(era >= 7 ? 'general' : 'chief');
  if (era >= 6) kinds.push('bear');
  return kinds;
}
function defensePower() {
  return W.jobs.soldier * 12 + buildings.filter(b => b.kind === 'tower').length * 18 + onlineCount() * 15 + W.pop * 1.5;
}
function nightForecast() {
  const kinds = nightCompositionPreview();
  const power = kinds.reduce((s, k) => s + BEASTS[k].hp / 10 + BEASTS[k].dmg, 0) * (1 + W.era * 0.3);
  return { count: kinds.length, power: Math.round(power), defense: Math.round(defensePower()),
    kinds: [...new Set(kinds)], verdict: defensePower() >= power ? '防线占优' : defensePower() >= power * 0.6 ? '势均力敌' : '防线吃紧，速速布防！' };
}
let forecastCache = null, forecastDay = -1;
function nightCompositionPreview() {
  if (forecastDay !== W.day || !forecastCache) { forecastCache = nightComposition(); forecastDay = W.day; }
  return forecastCache;
}
function startNight() {
  W.phase = 'night'; W.phaseT = NIGHT_SEC;
  const kinds = nightCompositionPreview();
  const scale = (1 + W.era * 0.35) * (1 + (Math.max(1, onlineCount()) - 1) * 0.25);
  kinds.forEach((kind, i) => {
    const a = (i / kinds.length) * Math.PI * 2 + rand(-0.3, 0.3), r = rand(46, 56);
    const d = BEASTS[kind];
    beasts.push({ id: nextId++, kind, x: Math.cos(a) * r, z: Math.sin(a) * r, dir: 0,
      hp: Math.round(d.hp * scale), maxHp: Math.round(d.hp * scale), dmg: d.dmg * (1 + W.era * 0.22), cd: 0, stunT: 0 });
  });
  announce(`🌙 夜幕降临！${kinds.length} 个敌人来袭，守住${ERAS[W.era].core}到天亮！`);
  fx('night', 0, 0, {}); saveWorld();
}
function endNight(cleared) {
  if (W.phase !== 'night') return;
  beasts.length = 0;
  W.phase = 'day'; W.phaseT = DAY_SEC; W.day++;
  W.nightsInEra++; W.best = Math.max(W.best, W.nightsInEra);
  for (const p of players.values()) { p.nights++; savePlayer(p); maybeArtifact(p, 0.25); }
  // 睡眠结算：睡满者今日产出+10%，人心+3
  let restedCount = 0;
  for (const v of villagers) { v.rested = v.slept >= SLEEP_SEC * 0.8; if (v.rested) restedCount++; v.slept = 0; }
  if (restedCount >= villagers.length * 0.5) W.morale = clamp(W.morale + 3, 0, 100);
  // 科技每夜进账（朝贡/贝币/书同文/丝路等）
  if (mods().nightlyCoin > 0) { const cur = currency(); addStock({ [cur]: mods().nightlyCoin }); announce(`💰 贸易/朝贡进账 ${RES[cur][0]}+${mods().nightlyCoin}`); }
  // 吃饭与人口
  const need = Math.ceil(W.pop * 0.6), ate = eatFood(need);
  if (ate < need) {
    const starved = Math.max(1, Math.floor((need - ate) / 4));
    W.pop = Math.max(5, W.pop - starved); W.morale = clamp(W.morale - 12, 0, 100);
    announce(`🍂 粮食不足！族人挨饿，人口-${starved}，人心大跌`);
  } else {
    W.morale = clamp(W.morale + 2 + mods().moraleAdd * 0.1, 0, 100);
    if (foodTotal() > W.pop && W.pop < popCap() && W.morale > 45) {
      const born = 1 + Math.floor(Math.random() * 3);
      W.pop = Math.min(popCap(), W.pop + born);
      announce(`👶 部落添丁！人口 ${W.pop}/${popCap()}`);
    } else if (W.pop >= popCap()) announce(`🏠 住房已满（${W.pop}/${popCap()}），多盖房屋才能添丁`);
  }
  W.coreHp = Math.min(coreMax(), W.coreHp + coreMax() * 0.15);
  announce(`🌄 天亮了！守住第 ${W.day - 1} 夜${cleared ? '（怪潮全清，提前天亮）' : '（残敌退散）'}，进入第 ${W.day} 天`);
  forecastCache = null; forecastDay = -1;
  genDecisions(); syncVillagers();
  checkBoom(); checkEra(); saveWorld();
}

/* ================= 移动与 AI ================= */
function moveToward(e, x, z, speed, dt, range = 0) {
  const dx = x - e.x, dz = z - e.z, d = Math.hypot(dx, dz);
  if (d <= range || d < 0.01) return d;
  const step = Math.min(d - range, speed * dt);
  e.x += dx / d * step; e.z += dz / d * step; e.dir = Math.atan2(dz, dx);
  const r = Math.hypot(e.x, e.z);
  if (r > MAP_R) { e.x *= MAP_R / r; e.z *= MAP_R / r; }
  return Math.hypot(x - e.x, z - e.z);
}
function nearest(list, e, filter = () => true) {
  let best = null, bd = 1e9;
  for (const o of list) { if (!filter(o)) continue; const d = dist(e, o); if (d < bd) { bd = d; best = o; } }
  return best;
}
function claimedCount(type, id, except) {
  return villagers.filter(v => v !== except && v.target && v.target.type === type && v.target.id === id).length;
}
function pickNode(v, kinds, center = null, radius = 1e9) {
  let best = null, bs = 1e9;
  for (const n of nodes) {
    if (n.hp <= 0 || !kinds.includes(n.kind)) continue;
    if (center && distXZ(center.x, center.z, n) > radius) continue;
    const score = dist(v, n) + claimedCount('node', n.id, v) * 14;
    if (score < bs) { bs = score; best = n; }
  }
  return best;
}
function shouldSleep(v) {
  if (W.rally.on || W.phase !== 'night') return false;
  if (commanderOf(v)) return false; // 跟着副村长当值，不睡觉（夜里敌潮照常参战）
  if (beasts.length > 0 && v.job === 'soldier') return false; // 敌潮士兵全醒，非士兵继续睡
  if (v.slept >= SLEEP_SEC) return false;
  if (v.job === 'soldier') {
    const firstHalf = W.phaseT > NIGHT_SEC / 2;
    const shift = v.id % 2 === 0; // 一半上半夜守、一半下半夜守
    return firstHalf ? !shift : shift;
  }
  return true;
}
function homePoint(v) {
  const houses = buildings.filter(b => b.kind === 'house');
  if (houses.length) { const h = houses[v.id % houses.length]; return { x: h.x + Math.cos(v.homeA) * 2.2, z: h.z + Math.sin(v.homeA) * 2.2 }; }
  return { x: Math.cos(v.homeA) * 4.2, z: Math.sin(v.homeA) * 4.2 };
}
function fieldAction(b, actor, seedKey) {
  // 返回 true 表示已处理（播种/收获）
  if (b.bstate === 'ready') {
    const y = { millet: { millet: 6, milletSeed: 1 }, wheat: { wheat: 6, wheatSeed: 1 }, fruit: { fruit: 6, fruitSeed: 1 } }[b.crop] || { millet: 6 };
    const got = addYield(y, actor, 'farm');
    if (actor && actor.isPlayer) gain(actor, `收获${Object.entries(got).map(([k, v]) => `${RES[k][0]}+${v}`).join(' ')}`);
    if (b.crop === 'fruit') { b.bstate = 'growing'; b.btimer = 120; }  // 果树多年生，收获后继续长
    else { b.bstate = 'empty'; b.btimer = 0; }
    fx('harvest', b.x, b.z, {}); return true;
  }
  if (b.bstate === 'empty' || !b.bstate) {
    const seedFor = [['milletSeed', 'millet'], ['wheatSeed', 'wheat'], ['fruitSeed', 'fruit']];
    const have = seedKey ? seedFor.find(([s]) => s === seedKey && W.stock[s] > 0) : seedFor.find(([s]) => W.stock[s] > 0);
    if (seedKey && !have) { if (actor && actor.isPlayer) gain(actor, `没${RES[seedKey][0]}了，去采野果掉种子`, true); return false; }
    if (!have) { if (actor && actor.isPlayer) gain(actor, '没种子了，去采野果掉种子（粟种/小麦种/果种）', true); return false; }
    W.stock[have[0]]--; b.crop = have[1]; b.bstate = 'growing'; b.btimer = have[1] === 'fruit' ? 240 : 180;
    if (actor && actor.isPlayer) gain(actor, `播种${RES[have[0]][0]}，等待成熟`);
    fx('plant', b.x, b.z, {}); return true;
  }
  if (actor && actor.isPlayer) gain(actor, `作物生长中，还需约${Math.ceil(b.btimer)}秒`);
  return false;
}
function tryReclaim(x, z, actor) {
  if (W.era < 1 || !W.techs.has('milletFarm')) { if (actor && actor.isPlayer) gain(actor, '还没学会农耕（贾湖时代研究「粟作农耕」）', true); return null; }
  const fields = buildings.filter(b => b.kind === 'field').length;
  if (fields >= Math.ceil(W.pop / 2)) { if (actor && actor.isPlayer) gain(actor, `粟田已达上限（人口/2=${Math.ceil(W.pop / 2)}）`, true); return null; }
  return placeBuilding('field', x, z, 0, actor, true);
}
function placeBuilding(kind, x, z, rot, actor, quiet = false) {
  const def = BUILDS[kind];
  if (!def) { gain(actor, '没有这种建筑', true); return null; }
  if (W.era < def.era) { gain(actor, `${def.name}需${ERAS[def.era].name}时代`, true); return null; }
  if (def.tech && !W.techs.has(def.tech)) { gain(actor, `${def.name}需先研究「${TECHS[def.tech].name}」`, true); return null; }
  if (Math.hypot(x, z) > MAP_R - 2) { gain(actor, '超出地图范围', true); return null; }
  if (Math.hypot(x, z) < 4 && kind !== 'fence') { gain(actor, '离核心太近', true); return null; }
  const minD = def.row ? 1.7 : 3.0;
  if (buildings.some(b => distXZ(x, z, b) < (def.row && BUILDS[b.kind].row ? 1.7 : minD))) { if (!quiet) gain(actor, '位置被挡住了', true); return null; }
  if (!spend(def.cost)) { gain(actor, `材料不足：${def.name}需${costText(def.cost)}`, true); return null; }
  const hpMul = def.row ? mods().wallHp : 1;
  const info = db.prepare('INSERT INTO buildings(kind,x,z,hp,owner,bstate,crop,btimer,rot) VALUES(?,?,?,?,?,?,?,?,?)')
    .run(kind, r1(x), r1(z), Math.round(def.hp * hpMul), actor ? actor.name || '' : '', kind === 'field' ? 'empty' : '', 'millet', 0, rot || 0);
  const b = { id: Number(info.lastInsertRowid), kind, x: r1(x), z: r1(z), hp: def.hp * hpMul, maxHp: def.hp * hpMul,
    owner: actor ? actor.name || '' : '', rot: rot || 0, bstate: kind === 'field' ? 'empty' : '', crop: 'millet', btimer: 0, cd: 0 };
  buildings.push(b);
  if (actor && actor.isPlayer) { actor.builds++; gain(actor, `建成${def.name}`); }
  fx('build', b.x, b.z, { kind });
  if (kind === 'pen') ensureLivestock(true);
  saveWorld();
  return b;
}
function ensureLivestock(announceIt = false) {
  const pens = buildings.filter(b => b.kind === 'pen');
  if (!pens.length || W.era < 1) return;
  const cap = pens.length * 6;
  const want = [['pig', 2], ['dog', 1]];
  if (W.era >= 2) want.push(['chicken', 2]);
  for (const [kind, n] of want) {
    let have = livestock.filter(l => l.kind === kind).length;
    while (have < n && livestock.length < cap) {
      const pen = pick(pens);
      const info = db.prepare('INSERT INTO livestock(kind,x,z,hp,owner,prodT,fedT,young) VALUES(?,?,?,?,?,0,0,0)').run(kind, pen.x, pen.z, 50, '');
      livestock.push({ id: Number(info.lastInsertRowid), kind, x: pen.x + rand(-1.5, 1.5), z: pen.z + rand(-1.5, 1.5), hp: 50, owner: '', prodT: 0, fedT: 0, young: 0, dir: 0, cd: 0, wanderT: 0, tx: pen.x, tz: pen.z });
      have++;
      if (announceIt) announce(`🐷 兽栏添了${{ pig: '家猪', dog: '狗', chicken: '鸡' }[kind]}`);
    }
  }
}
const RECIPES = [
  { in: { hide: 3 }, out: { armor: 1 }, name: '制皮甲' },
  { in: { millet: 3 }, out: { wine: 1 }, name: '酿酒' },
  { in: { iron: 2, wood: 1 }, out: { weapon: 1 }, name: '打铁兵' },
  { in: { jade: 1 }, out: { jadeWare: 1 }, name: '磨玉饰' },
  { in: { silk: 2 }, out: { wine: 0, silk: 0 }, name: '织锦', special: () => addStock({ coin: 6 }) },
];
function craftOnce() {
  for (const r of RECIPES) {
    if (r.name === '织锦' && W.era < 8) continue;
    if (canAfford(r.in)) { spend(r.in); if (r.special) r.special(); else addStock(r.out); return r.name; }
  }
  return null;
}
function autoWork(p) {
  const jobs = { hunter: 0, gatherer: 0, logger: 0, quarryman: 0, reclaimer: 0, farmer: 0, herder: 0, craftsman: 0, soldier: 0 };
  let left = W.pop;
  jobs.soldier = Math.min(left, Math.max(2, Math.round(W.pop * 0.2))); left -= jobs.soldier;  // 士兵约20%
  const fields = buildings.filter(b => b.kind === 'field').length;
  const gaps = [];
  if (W.stock.wood < 90) gaps.push(['logger', 90 - W.stock.wood]);
  if (W.stock.stone < 70) gaps.push(['quarryman', 70 - W.stock.stone]);
  if (foodTotal() < W.pop * 4) gaps.push(['gatherer', W.pop * 4 - foodTotal()]);
  if (W.era >= 1 && W.techs.has('milletFarm') && fields < W.pop / 2 && foodTotal() < W.pop * 6) gaps.push(['reclaimer', 30]);
  if (W.era >= 1 && fields > 0) gaps.push(['farmer', fields * 6]);
  if (W.era >= 1 && livestock.length) gaps.push(['herder', 12]);
  if (W.era >= 2) gaps.push(['craftsman', 15]);
  if (!gaps.length) gaps.push(['gatherer', 10], ['logger', 10]);
  const totalGap = gaps.reduce((s, g) => s + g[1], 0);
  for (const [job, gap] of gaps) { const n = Math.min(left, Math.max(1, Math.round(left * gap / totalGap))); jobs[job] += n; }
  // 修正超额/不足（不足补采集，猎手永不自动派）
  let sum = Object.values(jobs).reduce((a, b) => a + b, 0);
  while (sum > W.pop) { for (const k of ['craftsman', 'herder', 'reclaimer', 'gatherer', 'quarryman', 'logger', 'farmer']) if (jobs[k] > 0 && sum > W.pop) { jobs[k]--; sum--; } }
  if (sum < W.pop) jobs.gatherer += W.pop - sum;
  W.jobs = jobs; syncVillagers();
  gain(p, `已按仓库缺口分工：${Object.entries(jobs).filter(([, n]) => n).map(([j, n]) => `${JOBS[j]}${n}`).join(' ')}（打猎不自动派）`);
  saveWorld();
}

function rallyTargetFor(v) {
  const R = W.rally;
  if (R.task === 'follow') {
    const by = R.by && [...players.values()].includes(R.by) ? R.by : null;
    const cx = by ? by.x : R.x, cz = by ? by.z : R.z;
    const a = (v.id % 12) / 12 * Math.PI * 2;
    return { type: 'point', x: cx + Math.cos(a) * 2.6, z: cz + Math.sin(a) * 2.6, range: 0.6, action: 'follow' };
  }
  if (R.task === 'chop' || R.task === 'quarry') {
    const kinds = R.task === 'chop' ? ['tree', 'bush'] : ['rock', 'copper', 'iron', 'jade', 'salt'];
    const n = pickNode(v, kinds, R, RALLY_R);
    return n ? { type: 'node', id: n.id, range: 1.9, action: 'work' } : null;
  }
  if (R.task === 'hunt') {
    const a = nearest(animals, v, x => distXZ(R.x, R.z, x) <= RALLY_R + 6 || claimedCount('animal', x.id, v) > 0);
    return a ? { type: 'animal', id: a.id, range: v.job === 'hunter' ? 6 : 1.9, action: 'fight' } : null;
  }
  if (R.task === 'plant') { /* 种植：只在已有田里播种/收获 */
    if (v.rallyDone) return rallyTargetForFollow(v);
    const fields = buildings.filter(b => b.kind === 'field' && distXZ(R.x, R.z, b) <= Math.max(R.r || 0, 2.6));
    const ready = fields.find(b => b.bstate === 'ready' && !claimedCount('building', b.id, v));
    if (ready) return { type: 'building', id: ready.id, range: 2.0, action: 'field' };
    const empty = fields.find(b => (b.bstate === 'empty' || !b.bstate) && !claimedCount('building', b.id, v));
    if (empty) return { type: 'building', id: empty.id, range: 2.0, action: 'field' };
    return rallyTargetForFollow(v);
  }
  if (R.task === 'reclaim' || R.task === 'farm') { /* 开垦：把荒地/平地开成田 */
    if (v.rallyDone) return rallyTargetForFollow(v);
    // 在圈内找一块没树没石没建筑的平地开垦（清完树石就能种）
    const offs = [[0,0],[3.2,0],[-3.2,0],[0,3.2],[0,-3.2],[3.2,3.2],[-3.2,3.2],[3.2,-3.2],[-3.2,-3.2],[6,0],[-6,0],[0,6],[0,-6]];
    for (let i = 0; i < offs.length; i++) {
      const [ox, oz] = offs[(v.id + (v.rallyTry || 0) + i) % offs.length];
      const x = R.x + ox, z = R.z + oz;
      if (Math.hypot(x, z) < 4.5) continue;
      if (nodes.some(n => n.hp > 0 && distXZ(x, z, n) < 2.6)) continue;
      if (buildings.some(b => distXZ(x, z, b) < 3.1)) continue;
      return { type: 'point', x, z, range: 0.8, action: 'reclaim' };
    }
    return rallyTargetForFollow(v); // 圈里还没清出平地，先待命
  }
  return { type: 'point', x: R.x, z: R.z, range: 3, action: 'follow' };
}
function rallyTargetForFollow(v) {
  const by = W.rally.by && [...players.values()].includes(W.rally.by) ? W.rally.by : null;
  const cx = by ? by.x : W.rally.x, cz = by ? by.z : W.rally.z;
  const a = (v.id % 12) / 12 * Math.PI * 2;
  return { type: 'point', x: cx + Math.cos(a) * 2.6, z: cz + Math.sin(a) * 2.6, range: 0.6, action: 'follow' };
}
/* 副村长带兵：夜里敌潮照常参战 > 附近敌潮先打敌 > 跟副村长打同一目标 > 编队跟随（副村长身后扇形） */
function commanderTargetFor(v, cmd) {
  const range = v.weapon === 'archer' ? 6.5 : 1.9;
  if (beasts.length) {
    const b = nearest(beasts, v);
    if (W.phase === 'night' || dist(v, b) < 22 || dist(cmd, b) < 22)
      return { type: 'beast', id: b.id, range: v.weapon === 'archer' ? 7 : 1.9, action: 'fight' };
  }
  const it = cmd.intent;
  if (it && (it.type === 'animal' || it.type === 'beast')) {
    const obj = it.type === 'animal' ? animals.find(a => a.id === it.id) : beasts.find(b => b.id === it.id);
    if (obj) return { type: it.type, id: obj.id, range, action: 'fight' };
  }
  const idx = v.commanderIdx || 0, count = Math.max(1, v.commanderCount || 1);
  const a = cmd.dir + Math.PI + (idx - (count - 1) / 2) * 0.55;
  const r = 2.3 + Math.floor(idx / 5) * 1.3;
  return { type: 'point', x: cmd.x + Math.cos(a) * r, z: cmd.z + Math.sin(a) * r, range: 0.6, action: 'follow' };
}
function jobTargetFor(v) {
  // 夜里敌潮在场：全醒参战
  if (beasts.length) {
    const b = nearest(beasts, v);
    if (v.job === 'soldier' || dist(v, b) < 20 || W.defense === 'sortie')
      return { type: 'beast', id: b.id, range: v.weapon === 'archer' && v.job === 'soldier' ? 7 : 1.9, action: 'fight' };
    const h = homePoint(v); return { type: 'point', x: h.x, z: h.z, range: 0.8, action: 'guard' };
  }
  switch (v.job) {
    case 'hunter': {
      const a = nearest(animals, v, x => x.kind !== 'mammoth');
      return a ? { type: 'animal', id: a.id, range: 6, action: 'fight' } : { type: 'point', x: rand(-8, 8), z: rand(-8, 8), range: 1, action: 'idle' };
    }
    case 'logger': { const n = pickNode(v, ['tree']); return n && { type: 'node', id: n.id, range: 1.9, action: 'work' }; }
    case 'quarryman': {
      const kinds = ['rock']; if (W.era >= 2) kinds.push('salt'); if (W.era >= 3) kinds.push('jade'); if (W.era >= 4) kinds.push('copper'); if (W.era >= 7) kinds.push('iron');
      const n = pickNode(v, kinds); return n && { type: 'node', id: n.id, range: 1.9, action: 'work' };
    }
    case 'gatherer': {
      if (v.id % 3 === 0) return { type: 'point', x: 30, z: -30, range: 2.5, action: 'fish' };  // 河边捞鱼拾贝
      const n = pickNode(v, ['bush']); return n ? { type: 'node', id: n.id, range: 1.9, action: 'work' }
        : { type: 'point', x: 30, z: -30, range: 2.5, action: 'fish' };
    }
    case 'reclaimer': {
      const fields = buildings.filter(b => b.kind === 'field').length;
      if (W.era >= 1 && W.techs.has('milletFarm') && fields < Math.ceil(W.pop / 2)) {
        const a = (v.id * 2.4) % (Math.PI * 2), r = 10 + (fields % 5) * 3.4;
        return { type: 'point', x: Math.cos(a) * r, z: Math.sin(a) * r, range: 0.8, action: 'reclaim' };
      }
      return jobTargetFor({ ...v, job: 'farmer' });
    }
    case 'farmer': {
      const fields = buildings.filter(b => b.kind === 'field');
      const ready = fields.find(b => b.bstate === 'ready' && !claimedCount('building', b.id, v));
      if (ready) return { type: 'building', id: ready.id, range: 2.0, action: 'field' };
      const empty = fields.find(b => b.bstate === 'empty' && !claimedCount('building', b.id, v));
      if (empty) return { type: 'building', id: empty.id, range: 2.0, action: 'field' };
      const growing = fields[0];
      if (growing) return { type: 'building', id: growing.id, range: 2.4, action: 'tend' };
      const n = pickNode(v, ['bush']); return n && { type: 'node', id: n.id, range: 1.9, action: 'work' };
    }
    case 'herder': {
      const pen = buildings.find(b => b.kind === 'pen');
      const c = pen || { x: 6, z: 6 };
      const a = Date.now() / 4000 + v.id;
      return { type: 'point', x: c.x + Math.cos(a) * 3, z: c.z + Math.sin(a) * 3, range: 1.2, action: 'herd' };
    }
    case 'craftsman': {
      const shop = buildings.find(b => b.kind === 'jadeWorkshop' || b.kind === 'kiln');
      const c = shop || { x: 3, z: -3 };
      return { type: 'point', x: c.x + 2, z: c.z + 1, range: 1.0, action: 'craft' };
    }
    case 'soldier': {
      const towers = buildings.filter(b => b.kind === 'tower');
      const soldiers = villagers.filter(x => x.job === 'soldier');
      const idx = soldiers.indexOf(v);
      if (towers.length && idx >= 0 && idx < towers.length) {  // 夜里士兵优先驻塔
        const t = towers[idx]; return { type: 'point', x: t.x + 1.4, z: t.z, range: 0.7, action: 'guard' };
      }
      if (W.defense === 'line') {
        const walls = buildings.filter(b => BUILDS[b.kind].row);
        if (walls.length) { const w = walls[idx % walls.length]; return { type: 'point', x: w.x * 0.92, z: w.z * 0.92, range: 0.8, action: 'guard' }; }
        const a = idx / Math.max(1, soldiers.length) * Math.PI * 2;
        return { type: 'point', x: Math.cos(a) * 12, z: Math.sin(a) * 12, range: 0.8, action: 'guard' };
      }
      if (W.defense === 'sortie') {
        const a = Date.now() / 9000 + idx * 1.7;
        return { type: 'point', x: Math.cos(a) * 20, z: Math.sin(a) * 20, range: 1.5, action: 'guard' };
      }
      const a = idx / Math.max(1, soldiers.length) * Math.PI * 2;  // 守核心
      return { type: 'point', x: Math.cos(a) * 6.5, z: Math.sin(a) * 6.5, range: 0.8, action: 'guard' };
    }
    default: { // idle 围篝火坐/聊天/散步
      if (Math.random() < 0.4) return { type: 'point', x: rand(-14, 14), z: rand(-14, 14), range: 1, action: 'idle' };
      const h = homePoint(v); return { type: 'point', x: h.x, z: h.z, range: 0.8, action: Math.random() < 0.5 ? 'chat' : 'idle' };
    }
  }
}
function resolveTarget(v) {
  const t = v.target; if (!t) return null;
  if (t.type === 'node') { const n = nodeById(t.id); return n && n.hp > 0 ? { ...t, x: n.x, z: n.z, obj: n } : null; }
  if (t.type === 'animal') { const a = animals.find(x => x.id === t.id); return a ? { ...t, x: a.x, z: a.z, obj: a } : null; }
  if (t.type === 'beast') { const b = beasts.find(x => x.id === t.id); return b ? { ...t, x: b.x, z: b.z, obj: b } : null; }
  if (t.type === 'building') { const b = buildings.find(x => x.id === t.id); return b ? { ...t, x: b.x, z: b.z, obj: b } : null; }
  return t;
}
function tickVillager(v, dt) {
  v.maxHp = 60 + mods().hpAdd;
  if (shouldSleep(v)) {
    const h = homePoint(v);
    const d = moveToward(v, h.x, h.z, 5.5 * mods().speed, dt, 0.5);
    v.act = d > 0.7 ? 'walk' : 'sleep';
    if (v.act === 'sleep') { v.slept += dt; v.hp = Math.min(v.maxHp, v.hp + dt * 2); }
    v.target = null; return;
  }
  v.think -= dt; v.cd -= dt;
  const cmd = !W.rally.on ? commanderOf(v) : null; // 集合时全族听集合，平时听副村长
  let rt = resolveTarget(v);
  if (cmd) {
    if (!rt || v.think <= 0) { v.target = commanderTargetFor(v, cmd); v.think = 0.35; rt = resolveTarget(v); }
  } else if (!rt || (v.think <= 0 && (rt.action === 'idle' || rt.action === 'chat' || rt.action === 'guard' || rt.action === 'herd' || rt.action === 'follow'))) {
    v.target = W.rally.on ? rallyTargetFor(v) : jobTargetFor(v);
    v.think = rand(0.6, 1.4);
    rt = resolveTarget(v);
  }
  if (!rt) { v.act = 'idle'; return; }
  const range = rt.range || 1.9;
  const d = moveToward(v, rt.x, rt.z, (cmd ? 9.6 : W.rally.on ? 6.4 : 5.6) * mods().speed, dt, range); // 带兵跟得上副村长
  if (d > range + 0.05) { v.act = 'walk'; return; }
  // 到位执行
  switch (rt.action) {
    case 'work': {
      v.act = 'work';
      if (v.cd <= 0) {
        v.cd = 0.8;
        const match = (v.job === 'logger' && rt.obj.kind === 'tree') || (v.job === 'quarryman' && rt.obj.kind !== 'tree') || (v.job === 'gatherer' && rt.obj.kind === 'bush');
        if (damageNode(rt.obj, actorDamage(v) * (match ? 1.6 : 1), v)) v.target = null;
      }
      break;
    }
    case 'fight': {
      v.act = 'fight';
      if (v.cd <= 0) {
        v.cd = 0.9;
        const def = rt.type === 'beast' ? BEASTS[rt.obj.kind] : ANIMALS[rt.obj.kind];
        const dmg = actorDamage(v) * counterMul(v, rt.obj, def);
        if (rt.type === 'beast') damageBeast(rt.obj, dmg, v); else damageAnimal(rt.obj, dmg, v);
        if (!resolveTarget(v)) v.target = null;
      }
      break;
    }
    case 'field': v.act = 'work'; if (fieldAction(rt.obj, v, W.rally.task === 'plant' ? W.rally.seed : null) || rt.obj.bstate === 'growing') { if (W.rally.on) v.rallyDone = true; v.target = null; } break;
    case 'tend': v.act = 'work'; if (v.cd <= 0) { v.cd = 3; if (Math.random() < 0.3) addYield({ fruit: 1 }, v, 'farm'); v.target = null; } break;
    case 'reclaim': {
      v.act = 'work';
      const b = tryReclaim(rt.x, rt.z, v);
      if (b && W.rally.on) { if (W.rally.task === 'farm') fieldAction(b, v); v.rallyDone = true; }
      else if (W.rally.on) { v.rallyTry = (v.rallyTry || 0) + 1; if (v.rallyTry > 14) v.rallyDone = true; }
      v.target = null; v.think = 0.3; break;
    }
    case 'fish': v.act = 'work'; if (v.cd <= 0) { v.cd = 2.2; addYield({ fishMeat: 1 }, v, 'gather'); if (Math.random() < 0.35) addStock({ shell: 1 }); if (Math.random() < 0.2) seedRolls(v); } break;
    case 'herd': {
      v.act = 'work';
      if (v.cd <= 0) {
        v.cd = 4;
        for (const l of livestock) if (l.fedT <= 0 && (spend({ fruit: 1 }) || spend({ millet: 1 }))) l.fedT = 150;
      }
      break;
    }
    case 'craft': {
      v.act = 'work'; v.craftT -= dt * mods().craft * (W.boostT > 0 ? 2 : 1);
      if (v.craftT <= 0) { v.craftT = 14; craftOnce(); }
      break;
    }
    case 'guard': v.act = 'guard'; break;
    case 'chat': v.act = 'chat'; break;
    case 'follow': v.act = 'idle'; break;
    default: v.act = 'idle';
  }
  // 篝火/房屋回血
  for (const b of buildings) if ((b.kind === 'campfire' && dist(v, b) < 4) || (b.kind === 'house' && dist(v, b) < 3.5)) v.hp = Math.min(v.maxHp, v.hp + dt * 3);
}
function tickPlayer(p, dt) {
  const es = equipStats(p);
  p.maxHp = 100 + mods().hpAdd + es.hp;
  p.hp = Math.min(p.hp, p.maxHp);
  p.cd -= dt;
  const speed = 9.5 * mods().speed * (1 + es.speed / 100);
  if (p.moveVec && (p.moveVec.dx || p.moveVec.dz)) {
    const m = Math.hypot(p.moveVec.dx, p.moveVec.dz) || 1;
    const mag = Math.min(1, m); // 摇杆幅度
    p.x += p.moveVec.dx / m * speed * mag * dt; p.z += p.moveVec.dz / m * speed * mag * dt;
    p.dir = Math.atan2(p.moveVec.dz, p.moveVec.dx); p.act = 'walk';
    const r = Math.hypot(p.x, p.z); if (r > MAP_R) { p.x *= MAP_R / r; p.z *= MAP_R / r; }
  } else if (p.moveTarget) {
    const d = moveToward(p, p.moveTarget.x, p.moveTarget.z, speed, dt, 0.15);
    p.act = d > 0.2 ? 'walk' : 'idle';
    if (d <= 0.2) p.moveTarget = null;
  } else if (p.intent) {
    const it = p.intent;
    let tx = it.x, tz = it.z, obj = null, range = 2.1;
    if (it.type === 'node') { obj = nodeById(it.id); if (!obj || obj.hp <= 0) { p.intent = null; } else { tx = obj.x; tz = obj.z; } }
    else if (it.type === 'animal') { obj = animals.find(a => a.id === it.id); if (!obj) p.intent = null; else { tx = obj.x; tz = obj.z; range = 2.0; } }
    else if (it.type === 'beast') { obj = beasts.find(b => b.id === it.id); if (!obj) p.intent = null; else { tx = obj.x; tz = obj.z; range = 2.0; } }
    else if (it.type === 'building') { obj = buildings.find(b => b.id === it.id); if (!obj) p.intent = null; else { tx = obj.x; tz = obj.z; range = 2.3; } }
    if (p.intent) {
      const d = moveToward(p, tx, tz, speed, dt, range);
      if (d > range + 0.05) p.act = 'walk';
      else if (p.cd <= 0) {
        p.cd = 0.7; p.act = 'fight';
        if (it.type === 'node') { if (damageNode(obj, actorDamage(p), p)) p.intent = null; }
        else if (it.type === 'animal') damageAnimal(obj, actorDamage(p), p);
        else if (it.type === 'beast') damageBeast(obj, actorDamage(p), p);
        else if (it.type === 'building') { fieldAction(obj, p); p.intent = null; }
        else if (it.type === 'reclaim') { const b = tryReclaim(it.x, it.z, p); if (b) fieldAction(b, p); p.intent = null; }
        else if (it.type === 'swing') p.intent = null;
      }
    }
  } else p.act = 'idle';
  // 拾取爆装：自动装备更强者
  for (let i = drops.length - 1; i >= 0; i--) {
    const d = drops[i];
    if (dist(p, d) < 1.9) {
      drops.splice(i, 1);
      const cur = p.equip[d.slot];
      if (equipScore(d) > equipScore(cur)) {
        if (cur) p.bag.push(cur);
        p.equip[d.slot] = { name: d.name, rarity: d.rarity, slot: d.slot, stats: d.stats };
        gain(p, `拾取并装备【${RARITIES[d.rarity][0]}】${d.name}`);
      } else { p.bag.push({ name: d.name, rarity: d.rarity, slot: d.slot, stats: d.stats }); gain(p, `拾取【${RARITIES[d.rarity][0]}】${d.name}（不如现装备，已收起）`); }
      fx('pickup', p.x, p.z, { rarity: d.rarity }); savePlayer(p);
    }
  }
  for (const b of buildings) if ((b.kind === 'campfire' && dist(p, b) < 4) || (b.kind === 'house' && dist(p, b) < 3.5)) p.hp = Math.min(p.maxHp, p.hp + dt * 4);
  if (Math.hypot(p.x, p.z) < 5) p.hp = Math.min(p.maxHp, p.hp + dt * 2);
}

function tickAnimal(a, dt) {
  const d = ANIMALS[a.kind];
  a.cd -= dt; a.aggroT -= dt;
  if (a.aggroT <= 0) a.aggro = null;
  if (a.stunT > 0) { a.stunT -= dt; return; }
  const foe = a.aggro && (a.aggro.isPlayer ? [...players.values()].includes(a.aggro) : villagers.includes(a.aggro)) ? a.aggro : null;
  if (foe && dist(a, foe) < 18) {
    if (d.flee) { // 鹿/鸡逃跑
      const dx = a.x - foe.x, dz = a.z - foe.z, m = Math.hypot(dx, dz) || 1;
      a.x += dx / m * d.speed * dt; a.z += dz / m * d.speed * dt; a.dir = Math.atan2(dz, dx);
    } else { // 野猪/狼/猛犸反击，拉开距离停手
      const dd = moveToward(a, foe.x, foe.z, d.speed, dt, 1.7);
      if (dd <= 1.9 && a.cd <= 0) {
        a.cd = 1.1;
        if (foe.isPlayer) hurtPlayer(foe, d.dmg); else hurtVillager(foe, d.dmg);
      }
    }
  } else {
    a.wanderT -= dt;
    if (a.wanderT <= 0) {
      a.wanderT = rand(2, 6);
      const ang = rand(0, Math.PI * 2), r = rand(16, 52);
      a.tx = Math.cos(ang) * r; a.tz = Math.sin(ang) * r;
    }
    moveToward(a, a.tx, a.tz, d.speed * 0.35, dt, 0.5);
  }
  // 硬禁区：不靠近核心半径9
  const r = Math.hypot(a.x, a.z);
  if (r < CORE_R) { const s = CORE_R / (r || 0.01); a.x *= s; a.z *= s; }
  const rr = Math.hypot(a.x, a.z);
  if (rr > MAP_R) { a.x *= MAP_R / rr; a.z *= MAP_R / rr; }
}
function tickBeast(b, dt) {
  const d = BEASTS[b.kind];
  b.cd -= dt;
  if (b.stunT > 0) { b.stunT -= dt; return; }
  // 目标：近处的人 > 挡路的墙/塔 > 核心
  let foe = null, fd = 13;
  for (const p of players.values()) { const dd = dist(b, p); if (dd < fd) { fd = dd; foe = p; } }
  for (const v of villagers) { const dd = dist(b, v); if (dd < fd) { fd = dd; foe = v; } }
  const wall = nearest(buildings, b, x => BUILDS[x.kind].row || x.kind === 'tower');
  if (foe && fd <= 13) {
    const dd = moveToward(b, foe.x, foe.z, d.speed, dt, 1.7);
    if (dd <= 1.95 && b.cd <= 0) { b.cd = 1.0; if (foe.isPlayer) hurtPlayer(foe, b.dmg); else hurtVillager(foe, b.dmg); }
  } else if (wall && dist(b, wall) < 2.6) {
    b.dir = Math.atan2(wall.z - b.z, wall.x - b.x);
    if (b.cd <= 0) { b.cd = 1.0; hurtBuilding(wall, b.dmg); }
  } else {
    const dd = moveToward(b, 0, 0, d.speed, dt, 3.2);
    if (dd <= 3.5 && b.cd <= 0) { b.cd = 1.0; hurtCore(b.dmg); fx('coreHit', 0, 0, {}); }
  }
}
function tickLivestock(l, dt) {
  l.cd -= dt; l.fedT = Math.max(0, l.fedT - dt);
  if (l.young) { l.prodT += dt; if (l.prodT > 300) { l.young = 0; l.prodT = 0; } }
  const pen = nearest(buildings.filter(b => b.kind === 'pen'), l) || { x: 6, z: 6 };
  if (l.kind === 'dog' && beasts.length) {
    const b = nearest(beasts, l);
    if (b && dist(l, b) < 18) {
      const dd = moveToward(l, b.x, b.z, 5.8, dt, 1.6);
      if (dd <= 1.9 && l.cd <= 0) { l.cd = 0.9; damageBeast(b, 9 * mods().dmg, null); }
      return;
    }
  }
  l.wanderT -= dt;
  if (l.wanderT <= 0) { l.wanderT = rand(2, 5); l.tx = pen.x + rand(-3, 3); l.tz = pen.z + rand(-3, 3); }
  moveToward(l, l.tx, l.tz, 1.6, dt, 0.4);
  if (!l.young && W.phase === 'day') {
    l.prodT += dt * mods().livestock * (l.fedT > 0 ? 2 : 1) * (W.boostT > 0 ? 2 : 1);
    if (l.kind === 'pig' && l.prodT > 120) {
      l.prodT = 0; addYield({ boarMeat: 2 }, null, 'livestock');
      const pigs = livestock.filter(x => x.kind === 'pig' && !x.young).length;
      const cap = buildings.filter(b => b.kind === 'pen').length * 6;
      if (pigs >= 2 && l.fedT > 0 && livestock.length < cap && Math.random() < 0.4) {
        const info = db.prepare('INSERT INTO livestock(kind,x,z,hp,owner,prodT,fedT,young) VALUES(?,?,?,?,?,0,0,1)').run('pig', l.x, l.z, 30, '');
        livestock.push({ id: Number(info.lastInsertRowid), kind: 'pig', x: l.x, z: l.z, hp: 30, owner: '', prodT: 0, fedT: 0, young: 1, dir: 0, cd: 0, wanderT: 0, tx: l.x, tz: l.z });
        announce('🐖 家猪下崽了');
      }
    }
    if (l.kind === 'chicken' && l.prodT > 75) { l.prodT = 0; addYield({ egg: 1 }, null, 'livestock'); }
    if (l.kind === 'dog' && l.prodT > 240) { l.prodT = 0; if (Math.random() < 0.5) addStock({ hide: 1 }); }
  }
}
function tickBuilding(b, dt) {
  b.cd -= dt;
  if (b.kind === 'field' && b.bstate === 'growing') {
    b.btimer -= dt * mods().farm;
    if (b.btimer <= 0) { b.bstate = 'ready'; b.btimer = 0; fx('cropReady', b.x, b.z, {}); }
  }
  if (b.kind === 'kiln' && b.cd <= 0) { b.cd = 45; if (spend({ wood: 1 })) addYield({ pottery: 2 }, null, 'craft'); }
  if (b.kind === 'jadeWorkshop' && b.cd <= 0) { b.cd = 75; if (spend({ stone: 2 })) addYield({ jade: 1 }, null, 'craft'); }
  if (b.kind === 'tower' && b.cd <= 0) {
    // 要有人驻守（塔旁2.4内）才自动射箭，没人是摆设
    const manned = villagers.some(v => dist(v, b) <= 2.4) || [...players.values()].some(p => dist(p, b) <= 2.4);
    if (manned) {
      const range = mods().towerRange;
      const foe = nearest(beasts, b, x => dist(b, x) <= range);
      if (foe) {
        b.cd = 0.9;
        let dmg = mods().towerDmg;
        for (const p of players.values()) if (dist(p, b) <= 2.4) dmg *= 1 + equipStats(p).tower / 100;
        fx('arrow', b.x, b.z, { tx: r1(foe.x), tz: r1(foe.z) });
        damageBeast(foe, dmg, null);
      }
    }
  }
}
let duskAnnouncedDay = -1, rallyCheckT = 0, driftT = 90, livestockCheckT = 20;
function tick(dt) {
  // 计时器
  if (W.boostT > 0) { W.boostT -= dt; if (W.boostT <= 0) { W.boostT = 0; invalidateMods(); announce('🔥 原地爆发产出翻倍结束'); } }
  if (W.trainT > 0) W.trainT -= dt;
  W.phaseT -= dt;
  if (W.phase === 'day' && W.phaseT <= DUSK_SEC && duskAnnouncedDay !== W.day) {
    duskAnnouncedDay = W.day;
    const f = nightForecast();
    announce(`🌇 黄昏预警：今夜约${f.count}敌来袭（${f.kinds.join('/')}），敌势${f.power} vs 防线${f.defense}——${f.verdict}`);
  }
  if (W.phaseT <= 0) { if (W.phase === 'day') startNight(); else endNight(false); }
  // 猛犸（白天约10分钟一刷，首只约4分钟）
  if (W.phase === 'day' && !animals.some(a => a.kind === 'mammoth')) {
    W.mammothT -= dt;
    if (W.mammothT <= 0) {
      W.mammothT = rand(540, 660);
      const a = rand(0, Math.PI * 2), x = Math.cos(a) * 46, z = Math.sin(a) * 46;
      spawnAnimal('mammoth', x, z);
      const dirTxt = Math.abs(x) > Math.abs(z) ? (x > 0 ? '东' : '西') : (z > 0 ? '南' : '北');
      announce(`🦣 猛犸象出现在部落${dirTxt}边！900血，集合去猎它（30肉10骨）`);
      fx('mammoth', x, z, {});
    }
  }
  // 商队
  if (W.caravan) {
    W.caravan.t -= dt;
    if (W.caravan.t <= 0) { W.caravan = null; W.caravanT = rand(420, 720); announce('🐫 商队离开了'); }
  } else {
    W.caravanT -= dt;
    if (W.caravanT <= 0) { W.caravan = { x: 16, z: 12, t: 180 }; announce('🐫 商队到了！卖价+20%、买价-20%，停留3分钟'); fx('caravan', 16, 12, {}); }
  }
  driftT -= dt;
  if (driftT <= 0) { driftT = 90; for (const k of RES_KEYS) if (RES[k][1]) W.marketDrift[k] = clamp((W.marketDrift[k] || 1) * rand(0.92, 1.08), 0.7, 1.4); }
  livestockCheckT -= dt;
  if (livestockCheckT <= 0) { livestockCheckT = 30; ensureLivestock(false); }
  // 资源再生
  for (const n of nodes) if (n.hp <= 0 && n.respawnT > 0) {
    n.respawnT -= dt;
    if (n.respawnT <= 0) { n.hp = n.maxHp; broadcast({ t: 'node', id: n.id, hp: n.hp }); }
  }
  for (let i = drops.length - 1; i >= 0; i--) { drops[i].t -= dt; if (drops[i].t <= 0) drops.splice(i, 1); }
  // 集合完成判定
  if (W.rally.on && W.rally.task && W.rally.task !== 'follow') {
    rallyCheckT -= dt;
    if (rallyCheckT <= 0) {
      rallyCheckT = 1;
      const R = W.rally; let remain = 0;
      if (R.task === 'chop') remain = nodes.filter(n => (n.kind === 'tree' || n.kind === 'bush') && n.hp > 0 && distXZ(R.x, R.z, n) <= RALLY_R).length;
      else if (R.task === 'quarry') remain = nodes.filter(n => n.kind !== 'tree' && n.kind !== 'bush' && n.hp > 0 && distXZ(R.x, R.z, n) <= RALLY_R).length;
      else if (R.task === 'hunt') remain = animals.filter(a => distXZ(R.x, R.z, a) <= RALLY_R + 6).length;
      else if (R.task === 'reclaim' || R.task === 'farm') remain = villagers.filter(v => !v.rallyDone).length;
      else if (R.task === 'plant') remain = buildings.filter(b => b.kind === 'field' && distXZ(R.x, R.z, b) <= Math.max(R.r || 0, 2.6) && (b.bstate === 'ready' || b.bstate === 'empty' || !b.bstate)).length;
      if (remain === 0) {
        announce('📯 集合任务完成，全族回族长身边待命');
        W.rally.task = 'follow'; W.rally.r = 0;
        for (const v of villagers) { v.target = null; v.rallyDone = false; }
      }
    }
  }
  maintainAnimals();
  for (const p of [...players.values()]) tickPlayer(p, dt);
  for (const v of [...villagers]) if (villagers.includes(v)) tickVillager(v, dt);
  for (const a of [...animals]) if (animals.includes(a)) tickAnimal(a, dt);
  for (const b of [...beasts]) if (beasts.includes(b)) tickBeast(b, dt);
  for (const l of [...livestock]) tickLivestock(l, dt);
  for (const b of [...buildings]) if (buildings.includes(b)) tickBuilding(b, dt);
  W.morale = clamp(W.morale, 0, 100);
}

/* ================= 快照 ================= */
function defsPayload() {
  return {
    eras: ERAS,
    techs: Object.values(TECHS).map(t => ({ id: t.id, name: t.name, line: t.line, lineName: t.lineName, era: t.era, pre: t.pre, cost: t.cost, desc: t.desc })),
    builds: Object.fromEntries(Object.entries(BUILDS).map(([k, b]) => [k, { name: b.name, cost: b.cost, hp: b.hp, era: b.era, tech: b.tech || null, desc: b.desc, row: !!b.row, eraNames: b.eraNames || null }])),
    jobs: Object.fromEntries(Object.entries(JOBS).map(([k, name]) => [k, { name, era: JOB_ERA[k] }])),
    goods: Object.fromEntries(RES_KEYS.map(k => [k, { name: RES[k][0], price: RES[k][1] || null, tradable: !!RES[k][1] }])),
    artifacts: ARTIFACTS,
    sites: SITES,
  };
}
function snapshot() {
  const dusk = W.phase === 'day' && W.phaseT <= DUSK_SEC;
  return {
    t: 'snap', day: W.day, era: W.era, phase: W.phase, phaseT: Math.ceil(W.phaseT), dusk,
    coreHp: Math.ceil(W.coreHp), coreMax: coreMax(), coreName: ERAS[W.era].core,
    pop: W.pop, popCap: popCap(), morale: Math.round(W.morale), food: foodTotal(),
    stock: { ...W.stock }, jobs: { ...W.jobs }, techs: [...W.techs],
    players: [...players.values()].map(p => ({ id: p.id, uid: p.uid, name: p.name, role: p.role, soldiers: p.soldiers || 0, x: r1(p.x), z: r1(p.z), dir: r1(p.dir), hp: Math.ceil(p.hp), maxHp: Math.ceil(p.maxHp), title: p.title, act: p.act, kills: p.kills })),
    villagers: villagers.map(v => ({ id: v.id, job: v.job, x: r1(v.x), z: r1(v.z), dir: r1(v.dir), act: v.act, weapon: v.weapon,
      commanderUid: v.commanderUid || null, tgtType: v.target ? v.target.type : null, tgtId: v.target && v.target.id != null ? v.target.id : null })),
    // village 名单不在每份快照全量发，变化时才附带（见 broadcastSnapshots）；新玩家在 welcome 里拿到
    soldierTotal: W.jobs.soldier, assignedSoldiers: assignedSoldiersTotal(),
    animals: animals.map(a => ({ id: a.id, kind: a.kind, x: r1(a.x), z: r1(a.z), dir: r1(a.dir), hp: Math.ceil(a.hp), maxHp: a.maxHp })),
    beasts: beasts.map(b => ({ id: b.id, kind: b.kind, x: r1(b.x), z: r1(b.z), dir: r1(b.dir), hp: Math.ceil(b.hp), maxHp: b.maxHp })),
    livestock: livestock.map(l => ({ id: l.id, kind: l.kind, x: r1(l.x), z: r1(l.z), dir: r1(l.dir), hp: Math.ceil(l.hp), young: l.young })),
    drops: drops.map(d => ({ id: d.id, rarity: d.rarity, x: d.x, z: d.z, slot: d.slot, name: d.name })),
    buildings: buildings.map(b => ({ id: b.id, kind: b.kind, x: r1(b.x), z: r1(b.z), rot: b.rot, hp: Math.ceil(b.hp), maxHp: Math.ceil(b.maxHp), bstate: b.bstate, crop: b.crop })),
    rally: { on: W.rally.on, task: W.rally.task, x: r1(W.rally.x), z: r1(W.rally.z), r: W.rally.r },
    decisions: W.decisions.map(d => { const def = DECISION_POOL.find(x => x.key === d.key); return { id: d.id, title: def.title, desc: def.desc, options: def.options.map(o => ({ label: o.label, desc: o.desc })) }; }),
    boom: W.boomPending != null ? { era: W.boomPending, name: ERAS[W.boomPending].boom } : null,
    site: W.site, defense: W.defense,
    caravan: W.caravan ? { on: true, x: W.caravan.x, z: W.caravan.z, t: Math.ceil(W.caravan.t) } : null,
    prices: prices(), currency: currency(), boostT: Math.ceil(W.boostT), best: W.best,
    nightInfo: (dusk || W.phase === 'night') ? nightForecast() : null,
    online: onlineCount(),
  };
}
/* 快照按人发：附带自己的 role（selfRole）。
   村子名单只在变化时附带一份（在线/职位/分配兵/猎杀变了才发），平时不占带宽；
   客户端 onSnap 见 m.village 才更新，welcome 里已给新玩家一份当前名单。 */
let lastVillageJson = null;
function broadcastSnapshots() {
  const base = snapshot();
  const village = villageRows();
  const vj = JSON.stringify(village);
  if (vj !== lastVillageJson) { base.village = village; lastVillageJson = vj; }
  for (const [ws, p] of players) send(ws, { ...base, selfRole: p.role, myRole: p.role, selfSoldiers: p.soldiers || 0, selfUid: p.uid });
}

/* ================= 协议处理 ================= */
const num = (v, d = 0) => Number.isFinite(+v) ? +v : d;
function handleJoin(ws, msg, ip) {
  const rawName = String(msg.name || '').trim().slice(0, 16);
  const name = rawName || '族长';
  let row = null;
  // 认人顺序：token > 名字；IP 只在没起名时兜底（同 IP 多人进村子不能串号成村长）
  if (msg.token) row = db.prepare('SELECT rowid AS uid, * FROM players WHERE token=?').get(String(msg.token));
  if (!row) row = db.prepare('SELECT rowid AS uid, * FROM players WHERE name=? ORDER BY updated DESC').get(name);
  if (!row && ip && !rawName) row = db.prepare('SELECT rowid AS uid, * FROM players WHERE last_ip=? ORDER BY updated DESC').get(ip);
  // 加入选择：choice village=加入村子 / guest=独立游玩；已定角色的老玩家跳过选择（忽略 choice）
  const choiceRaw = String(msg.choice || msg.mode || (msg.joinVillage === true ? 'village' : msg.joinVillage === false ? 'guest' : '')).toLowerCase();
  const choice = ['guest', 'independent', 'solo'].includes(choiceRaw) ? 'guest' : 'village'; // 无 choice 的旧客户端默认加入村子
  const isNew = !row;
  const token = row ? row.token : crypto.randomBytes(16).toString('hex');
  let equip = {}, bag = [], artifacts = [];
  try { equip = JSON.parse(row?.equip || '{}'); } catch {}
  try { bag = JSON.parse(row?.bag || '[]'); } catch {}
  try { artifacts = JSON.parse(row?.artifacts || '[]'); } catch {}
  const p = {
    id: nextId++, isPlayer: true, ws, token, name: row && row.name ? row.name : name, ip,
    firstIp: row?.first_ip || ip, x: clamp(num(row?.x, rand(-2, 2)), -MAP_R, MAP_R), z: clamp(num(row?.z, 4), -MAP_R, MAP_R),
    dir: 0, hp: row?.hp > 0 ? row.hp : 100, maxHp: 100, act: 'idle', cd: 0, fluteCd: 0,
    kills: row?.kills || 0, builds: row?.builds || 0, nights: row?.nights || 0,
    equip, bag, artifacts, title: row?.title || '', moveVec: null, moveTarget: null, intent: null,
    uid: row?.uid || null, role: row?.role || '', soldiers: Math.max(0, row?.soldiers | 0),
  };
  recomputeTitle(p);
  p.maxHp = 100 + mods().hpAdd + equipStats(p).hp;
  p.hp = clamp(p.hp, 1, p.maxHp);
  players.set(ws, p);
  savePlayer(p); // 先落库拿到 uid（savePlayer 不写 role/soldiers，不会覆盖村长操作）
  if (!p.uid) { const r = db.prepare('SELECT rowid AS uid FROM players WHERE token=?').get(token); if (r) p.uid = r.uid; }
  if (!(p.role in ROLE_RANK)) {
    // 还没定角色：按加入选择定；无村长时首个加入村子的人成为村长
    if (choice === 'guest') setRoleRow(token, 'guest', 0);
    else if (!W.chiefToken) { W.chiefToken = token; persistChiefToken(); setRoleRow(token, 'chief', 0); }
    else setRoleRow(token, 'member', 0);
  } else if (token === W.chiefToken && p.role !== 'chief') setRoleRow(token, 'chief', 0);
  else if (p.role === 'chief' && W.chiefToken && token !== W.chiefToken) setRoleRow(token, 'member', 0);
  if (p.role !== 'vice') p.soldiers = 0;
  syncVillagers(); // 副村长上线领回分配的兵
  send(ws, {
    t: 'welcome', id: p.id, uid: p.uid, token, name: p.name, isNew, role: p.role, soldiers: p.soldiers,
    nodes: nodes.map(n => ({ id: n.id, kind: n.kind, x: n.x, z: n.z, hp: Math.round(n.hp) })),
    buildings: snapshot().buildings, defs: defsPayload(), village: villageRows(),
    self: { artifacts: p.artifacts, title: p.title, equip: p.equip, kills: p.kills, builds: p.builds, nights: p.nights, role: p.role, soldiers: p.soldiers },
  });
  if (!isNew) gain(p, `欢迎回来，${p.name}（${ROLE_NAMES[p.role]}）${p.title ? '（' + p.title + '）' : ''}${p.role === 'vice' && p.soldiers ? `，你的 ${p.soldiers} 名士兵已跟上` : ''}`);
  else if (p.role === 'chief') gain(p, `👑 欢迎来到《进化》，${p.name}！你是村长，带领十口家族从周口店打猎求生${W.site ? '' : '，先选址逐水草而居'}；在「村子」面板任命副村长、分配士兵`);
  else if (p.role === 'member') gain(p, `🏘️ 欢迎加入村子，${p.name}！成员可走动、打猎、采集、聊天；建造/集合等需村长任命副村长`);
  else gain(p, `🚶 ${p.name} 独立游玩中：可走动、打猎、聊天；想入伙随时在「村子」面板加入村子`);
  announce(`${{ chief: '👑', vice: '⭐', member: '🏘️', guest: '🚶' }[p.role] || '👋'} ${p.name}（${ROLE_NAMES[p.role]}）进入部落（在线 ${onlineCount()}）`);
  savePlayer(p);
  return p;
}
function handleMessage(ws, msg, ip) {
  if (msg.t === 'ping') { send(ws, { t: 'pong', ts: msg.ts }); return; }
  if (msg.t === 'join') { handleJoin(ws, msg, ip); return; }
  const p = players.get(ws);
  if (!p) { send(ws, { t: 'gain', text: '请先加入游戏', err: true }); return; }
  switch (msg.t) {
    case 'move': {
      const dx = clamp(num(msg.dx), -1, 1), dz = clamp(num(msg.dz), -1, 1);
      p.moveVec = (dx || dz) ? { dx, dz } : null;
      if (dx || dz) { p.moveTarget = null; p.intent = null; }
      break;
    }
    case 'moveTo': {
      p.moveVec = null; p.intent = null;
      p.moveTarget = { x: clamp(num(msg.x), -MAP_R, MAP_R), z: clamp(num(msg.z), -MAP_R, MAP_R) };
      break;
    }
    case 'attack': {
      p.moveVec = null; p.moveTarget = null;
      let obj = null, type = null;
      if (msg.targetId != null) {
        obj = beasts.find(b => b.id === msg.targetId); type = 'beast';
        if (!obj) { obj = animals.find(a => a.id === msg.targetId); type = 'animal'; }
        if (!obj) { obj = nodeById(msg.targetId); type = 'node'; }
      }
      if (!obj) { // 无目标：打最近的敌人/猎物/资源点，再没有就原地挥砍
        obj = nearest(beasts, p, b => dist(p, b) < 6); type = 'beast';
        if (!obj) { obj = nearest(animals, p, a => dist(p, a) < 6); type = 'animal'; }
        if (!obj) { obj = nearest(nodes, p, n => n.hp > 0 && dist(p, n) < 4); type = 'node'; }
      }
      if (obj && type === 'node' && !requireRole(p, 1, '采集村子资源')) break; // 打猎/打敌人人人可，采集入仓需成员以上
      p.intent = obj ? { type, id: obj.id } : { type: 'swing', x: p.x + Math.cos(p.dir) * 1.5, z: p.z + Math.sin(p.dir) * 1.5 };
      p.cd = Math.min(p.cd, 0.05);
      break;
    }
    case 'reclaim': { // 右键地面：田地播种/收获、资源点采集、空地开垦
      p.moveVec = null; p.moveTarget = null;
      const x = clamp(num(msg.x), -MAP_R, MAP_R), z = clamp(num(msg.z), -MAP_R, MAP_R);
      const field = nearest(buildings.filter(b => b.kind === 'field'), { x, z }, b => distXZ(x, z, b) < 2.6);
      const node = nearest(nodes, { x, z }, n => n.hp > 0 && distXZ(x, z, n) < 2.6);
      if (field || node) { if (!requireRole(p, 1, field ? '种田/收获' : '采集村子资源')) break; }
      else if (!requireRole(p, 2, '开垦田地')) break; // 空地开垦=建造，需副村长以上
      if (field) p.intent = { type: 'building', id: field.id };
      else if (node) p.intent = { type: 'node', id: node.id };
      else p.intent = { type: 'reclaim', x, z };
      p.cd = Math.min(p.cd, 0.05);
      break;
    }
    case 'build': {
      if (!requireRole(p, 2, '建造')) break;
      const rot = Math.round(num(msg.rot) / 45) * 45 % 360;
      placeBuilding(String(msg.kind), clamp(num(msg.x), -MAP_R, MAP_R), clamp(num(msg.z), -MAP_R, MAP_R), rot, p);
      break;
    }
    case 'buildRow': {
      if (!requireRole(p, 2, '一排建造')) break;
      const kind = String(msg.kind), def = BUILDS[kind];
      if (!def || !def.row) { gain(p, '只有栅栏/夯土墙/石墙可一排建造', true); break; }
      const x1 = num(msg.x1), z1 = num(msg.z1), x2 = num(msg.x2), z2 = num(msg.z2);
      const len = Math.hypot(x2 - x1, z2 - z1), steps = Math.max(1, Math.min(40, Math.floor(len / 2) + 1));
      const rot = Math.round(Math.atan2(z2 - z1, x2 - x1) * 180 / Math.PI / 45) * 45;
      let built = 0;
      for (let i = 0; i < steps; i++) {
        const t = steps === 1 ? 0 : i / (steps - 1);
        if (placeBuilding(kind, x1 + (x2 - x1) * t, z1 + (z2 - z1) * t, rot, p, true)) built++;
      }
      gain(p, `一排建造${def.name}：建成 ${built}/${steps} 段（挡路/材料不够的已跳过）`, built === 0);
      break;
    }
    case 'demolish': {
      if (!requireRole(p, 2, '拆除建筑')) break;
      const b = buildings.find(x => x.id === msg.id);
      if (!b) { gain(p, '建筑不存在', true); break; }
      const refund = {};
      for (const [k, v] of Object.entries(BUILDS[b.kind].cost)) refund[k] = Math.floor(v / 2);
      addStock(refund);
      buildings = buildings.filter(x => x !== b);
      db.prepare('DELETE FROM buildings WHERE id=?').run(b.id);
      gain(p, `拆除${BUILDS[b.kind].name}，回收 ${Object.entries(refund).filter(([, v]) => v).map(([k, v]) => `${RES[k][0]}+${v}`).join(' ') || '无'}`);
      fx('demolish', b.x, b.z, { kind: b.kind }); saveWorld();
      break;
    }
    case 'whistle': { // 集合哨子：开菜单 / 中途立刻停止解散（不计时）
      if (!requireRole(p, 2, '吹集合哨子')) break;
      if (W.rally.on) {
        W.rally = { on: false, task: null, x: 0, z: 0, r: 0 };
        for (const v of villagers) { v.target = null; v.rallyDone = false; }
        announce('📯 解散！族人回原岗位');
      } else {
        W.rally = { on: true, task: null, x: r1(p.x), z: r1(p.z), r: 0, by: p };
        gain(p, '集合！选择任务：砍树/采石/打猎/开垦种植/跟随我');
        fx('whistle', p.x, p.z, {});
      }
      break;
    }
    case 'rallyTask': {
      if (!requireRole(p, 2, '下集合任务')) break;
      let task = String(msg.task || ''); if (task === 'mine') task = 'quarry';
      if (!['chop', 'quarry', 'hunt', 'reclaim', 'plant', 'farm', 'follow'].includes(task)) { gain(p, '集合任务不对', true); break; }
      const x = clamp(num(msg.x, p.x), -MAP_R, MAP_R), z = clamp(num(msg.z, p.z), -MAP_R, MAP_R);
      const seed = ['milletSeed', 'wheatSeed', 'fruitSeed'].includes(msg.seed) ? msg.seed : 'milletSeed';
      if (task === 'plant' && W.stock[seed] <= 0) { gain(p, `🌾 仓库没${RES[seed][0]}，先采野果掉种子`, true); break; }
      if (task === 'plant' && !buildings.some(b => b.kind === 'field' && distXZ(x, z, b) <= RALLY_R)) {
        gain(p, '🌱 这里还没开垦成田！先集合「开垦」把荒地开成田，再种植', true); break; }
      W.rally = { on: true, task, x: r1(x), z: r1(z), r: task === 'follow' ? 0 : (task === 'plant' ? 2.6 : RALLY_R), seed, by: p };
      for (const v of villagers) { v.target = null; v.rallyDone = false; v.think = 0; }
      const label = { chop: '🪓 砍树', quarry: '⛏️ 采石', hunt: '🏹 打猎', reclaim: '🌱 开垦（开荒地成田）', plant: '🌾 种植（播种/收获）', farm: '🌾 开垦种植', follow: '🚶 跟随我' }[task];
      announce(`📯 集合${label}${task === 'plant' ? '（' + RES[seed][0] + '）' : task === 'follow' ? '' : '，圈内清完露出平地'}，全族出发！中途点哨子立刻停止`);
      fx('rally', x, z, { task });
      break;
    }
    case 'autoWork': if (requireRole(p, 2, '自动分工')) autoWork(p); break;
    case 'setJobs': {
      if (!requireRole(p, 2, '调整工作分工')) break;
      const jobs = msg.jobs || {};
      let sum = 0;
      for (const [k, v] of Object.entries(jobs)) {
        if (!(k in JOBS)) { gain(p, `未知工种 ${k}`, true); return; }
        const n = Math.max(0, Math.floor(num(v)));
        if (n > 0 && JOB_ERA[k] > W.era) { gain(p, `${JOBS[k]}需${ERAS[JOB_ERA[k]].name}时代解锁`, true); return; }
        sum += n;
      }
      if (sum > W.pop) { gain(p, `工种总人数 ${sum} 超过人口 ${W.pop}`, true); break; }
      for (const k of Object.keys(JOBS)) W.jobs[k] = Math.max(0, Math.floor(num(jobs[k])));
      syncVillagers();
      gain(p, `工种已调整：${Object.entries(W.jobs).filter(([, n]) => n).map(([j, n]) => `${JOBS[j]}${n}`).join(' ') || '全员闲置'}（闲置 ${W.pop - sum}）`);
      saveWorld();
      break;
    }
    case 'research': {
      if (!requireRole(p, 2, '研究科技')) break;
      const t = TECHS[String(msg.id)];
      if (!t) { gain(p, '没有这项科技', true); break; }
      if (W.techs.has(t.id)) { gain(p, `已研究「${t.name}」`, true); break; }
      if (t.era > W.era) { gain(p, `「${t.name}」需${ERAS[t.era].name}时代`, true); break; }
      if (t.pre && !W.techs.has(t.pre)) { gain(p, `「${t.name}」需先研究前置「${TECHS[t.pre].name}」`, true); break; }
      if (!spend(t.cost)) { gain(p, `材料不足：「${t.name}」需${costText(t.cost)}`, true); break; }
      W.techs.add(t.id); invalidateMods();
      announce(`🔬 研究完成【${t.name}】（${t.lineName}线）：${t.desc}（科技 ${W.techs.size}/54）`);
      fx('research', p.x, p.z, { id: t.id });
      maybeArtifact(p, 0.08); checkEra(); saveWorld();
      break;
    }
    case 'decision': if (requireRole(p, 2, '部落决策')) applyDecision(String(msg.id), msg.choice, p); break;
    case 'boom': if (requireRole(p, 2, '科技爆炸抉择')) applyBoom(String(msg.choice), p); break;
    case 'site': {
      if (!requireRole(p, 2, '部落选址')) break;
      const site = String(msg.site || '');
      if (!SITES[site]) { gain(p, '选址不对（河边/草原/山脚/林地）', true); break; }
      if (W.site) { gain(p, `已选址【${SITES[W.site].name}】，不能更改`, true); break; }
      W.site = site; invalidateMods();
      announce(`🏕️ 部落选址【${SITES[site].name}】：${SITES[site].desc}`);
      saveWorld();
      break;
    }
    case 'defense': {
      if (!requireRole(p, 2, '调整布防')) break;
      const mode = String(msg.mode || msg.preset || msg.defense || '');
      if (!['core', 'line', 'sortie'].includes(mode)) { gain(p, '布防预设不对（守核心/守防线/出击）', true); break; }
      W.defense = mode;
      for (const v of villagers) if (v.job === 'soldier') v.target = null;
      announce(`🛡️ 布防预设：${{ core: '守核心', line: '守防线', sortie: '出击' }[mode]}`);
      saveWorld();
      break;
    }
    case 'trade': if (requireRole(p, 2, '市场交易')) applyTrade(p, String(msg.res||msg.good||''), msg.amt||msg.qty||10, String(msg.dir||msg.side||'sell')); break;
    case 'village': handleVillage(p, msg); break;
    case 'joinVillage': joinVillage(p); break;
    case 'chat': {
      const text = String(msg.text || '').trim().slice(0, 200);
      if (text) broadcast({ t: 'chat', name: p.name, text });
      break;
    }
    case 'flute': {
      if (p.fluteCd > 0) { gain(p, `骨笛冷却中（${Math.ceil(p.fluteCd)}秒）`, true); break; }
      p.fluteCd = 20;
      fx('flute', p.x, p.z, {});
      if (W.techs.has('boneFlute')) {
        for (const b of beasts) if (dist(p, b) < 22) b.stunT = Math.max(b.stunT, 3);
        for (const a of animals) if (dist(p, a) < 22) { a.aggro = null; a.stunT = Math.max(a.stunT, 2); }
        W.morale = clamp(W.morale + 3, 0, 100);
        announce(`🎵 ${p.name} 吹响七孔骨笛，野兽惊退、人心安定`);
      } else {
        W.morale = clamp(W.morale + 1, 0, 100);
        gain(p, '吹响骨笛（研究「七孔骨笛」后可惊退野兽）');
      }
      break;
    }
    case 'eat': {
      if (!requireRole(p, 1, '吃仓库食物')) break;
      if (p.hp >= p.maxHp - 0.5) { gain(p, '❤ 血量已满，不用吃东西'); break; }
      const HEAL = { meat: 35, boarMeat: 35, fishMeat: 28, birdMeat: 25, dogMeat: 25, millet: 20, wheat: 20, egg: 18, fruit: 15 };
      const key = FOOD_KEYS.find(k => W.stock[k] > 0);
      if (!key) { gain(p, '🍖 仓库没食物了！打猎/采果/种田先囤吃的', true); break; }
      W.stock[key]--; const healed = Math.min(HEAL[key] || 20, p.maxHp - p.hp);
      p.hp += healed; fx('heal', p.x, p.z, {});
      gain(p, `🍖 吃了${RES[key][0]}，回复 ${Math.round(healed)} 血（${Math.ceil(p.hp)}/${Math.ceil(p.maxHp)}）`);
      saveWorld(); savePlayer(p);
      break;
    }
    case 'admin': {
      if (!ADMIN) { gain(p, '管理员指令未开启', true); break; }
      const action = String(msg.action || '');
      if (action === 'startNight' && W.phase === 'day') startNight();
      else if (action === 'endNight' && W.phase === 'night') endNight(true);
      else if (action === 'evolve') evolve('管理员');
      else if (action === 'give') { for (const k of RES_KEYS) W.stock[k] += 100; announce('🎁 管理员发放物资（全资源+100）'); saveWorld(); }
      else gain(p, `未知管理员动作 ${action}`, true);
      break;
    }
    default: break;
  }
}

/* ================= HTTP + WS ================= */
const PUBLIC_DIR = path.join(__dirname, 'public');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml' };
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, era: W.era, eraName: ERAS[W.era].name, day: W.day, phase: W.phase, online: onlineCount(), pop: W.pop, uptime: Math.round(process.uptime()) }));
    return;
  }
  let rel = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
  const file = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!file.startsWith(PUBLIC_DIR)) { res.writeHead(403); res.end('forbidden'); return; }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('not found'); return; }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
});
// perMessageDeflate 压缩快照（实测 27.4KB→3.7KB）；threshold 以下小消息不压，省 CPU
const wss = new WebSocketServer({ server, maxPayload: 64 * 1024,
  perMessageDeflate: { threshold: 1024, zlibDeflateOptions: { level: 6 } } });
wss.on('connection', (ws, req) => {
  const ip = String(req.socket.remoteAddress || '').replace(/^::ffff:/, '');
  let msgCount = 0, windowStart = Date.now();
  ws.on('message', raw => {
    const now = Date.now();
    if (now - windowStart > 1000) { windowStart = now; msgCount = 0; }
    if (++msgCount > 200) return;
    let msg; try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg.t !== 'string') return;
    try { handleMessage(ws, msg, ip); } catch (e) { console.error('handle', msg.t, e); }
  });
  ws.on('close', () => {
    const p = players.get(ws);
    if (p) { savePlayer(p); players.delete(ws); syncVillagers(); announce(`👋 ${p.name} 离开部落（在线 ${onlineCount()}）${p.role === 'vice' && p.soldiers ? '，他的士兵回正常岗位' : ''}`); }
  });
  ws.on('error', () => {});
});
let lastTick = Date.now();
setInterval(() => {
  const now = Date.now();
  const dt = clamp((now - lastTick) / 1000, 0, 0.25);
  lastTick = now;
  try { tick(dt); } catch (e) { console.error('tick', e); }
  for (const p of players.values()) if (p.fluteCd > 0) p.fluteCd -= dt;
}, TICK_MS);
setInterval(() => { if (players.size) broadcastSnapshots(); }, SNAP_MS);
setInterval(() => { saveWorld(); for (const p of players.values()) savePlayer(p); }, SAVE_MS);
for (const sig of ['SIGINT', 'SIGTERM']) process.on(sig, () => { saveWorld(); for (const p of players.values()) savePlayer(p); process.exit(0); });
server.listen(PORT, HOST, () => console.log(`《进化》服务器 http://${HOST}:${PORT}/ 时代=${ERAS[W.era].name} 第${W.day}天 人口=${W.pop} 科技=${W.techs.size}/54 admin=${ADMIN}`));
