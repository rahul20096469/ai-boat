# Run from the project root: python3 test/make_fixtures.py  (needs: pip install protobuf)
# Independent fixture generator: builds the official V3 schema with Google's protobuf library (not my decoder)
from google.protobuf import descriptor_pb2 as D, descriptor_pool, message_factory
import json
F=D.FieldDescriptorProto
fd=D.FileDescriptorProto();fd.name='md.proto';fd.package='up';fd.syntax='proto3'
def msg(name,fields,oneofs=()):
    m=fd.message_type.add();m.name=name
    for o in oneofs:m.oneof_decl.add().name=o
    for f in fields:
        n,num,t=f[0],f[1],f[2];x=m.field.add();x.name=n;x.number=num;x.type=t
        x.label=F.LABEL_REPEATED if (len(f)>3 and f[3]=='rep') else F.LABEL_OPTIONAL
        if t in(F.TYPE_MESSAGE,F.TYPE_ENUM):x.type_name=f[4] if len(f)>4 else ''
        if len(f)>5:x.oneof_index=f[5]
    return m
M,E,Dd,I,S,B=F.TYPE_MESSAGE,F.TYPE_ENUM,F.TYPE_DOUBLE,F.TYPE_INT64,F.TYPE_STRING,F.TYPE_BOOL
for en,vals in [('Type',['initial_feed','live_feed','market_info']),('RequestMode',['ltpc','full_d5','option_greeks','full_d30']),('MarketStatus',['PRE_OPEN_START','PRE_OPEN_END','NORMAL_OPEN','NORMAL_CLOSE','CLOSING_START','CLOSING_END'])]:
    e=fd.enum_type.add();e.name=en
    for i,v in enumerate(vals):x=e.value.add();x.name=v;x.number=i
msg('LTPC',[('ltp',1,Dd),('ltt',2,I),('ltq',3,I),('cp',4,Dd),('iep',5,Dd)])  # iep: an extra field an older schema lacks -> must be skipped
msg('Quote',[('bidQ',1,I),('bidP',2,Dd),('askQ',3,I),('askP',4,Dd)])
msg('MarketLevel',[('bidAskQuote',1,M,'rep','.up.Quote')])
msg('OHLC',[('interval',1,S),('open',2,Dd),('high',3,Dd),('low',4,Dd),('close',5,Dd),('vol',6,I),('ts',7,I)])
msg('MarketOHLC',[('ohlc',1,M,'rep','.up.OHLC')])
msg('OptionGreeks',[('delta',1,Dd),('theta',2,Dd),('gamma',3,Dd),('vega',4,Dd),('rho',5,Dd)])
msg('MarketFullFeed',[('ltpc',1,M,'o','.up.LTPC'),('marketLevel',2,M,'o','.up.MarketLevel'),('optionGreeks',3,M,'o','.up.OptionGreeks'),('marketOHLC',4,M,'o','.up.MarketOHLC'),('atp',5,Dd),('vtt',6,I),('oi',7,Dd),('iv',8,Dd),('tbq',9,Dd),('tsq',10,Dd),('casEligible',20,B)])
msg('IndexFullFeed',[('ltpc',1,M,'o','.up.LTPC'),('marketOHLC',2,M,'o','.up.MarketOHLC')])
msg('FullFeed',[('marketFF',1,M,'o','.up.MarketFullFeed',0),('indexFF',2,M,'o','.up.IndexFullFeed',0)],['u'])
msg('FirstLevelWithGreeks',[('ltpc',1,M,'o','.up.LTPC'),('firstDepth',2,M,'o','.up.Quote'),('optionGreeks',3,M,'o','.up.OptionGreeks'),('vtt',4,I),('oi',5,Dd),('iv',6,Dd)])
msg('Feed',[('ltpc',1,M,'o','.up.LTPC',0),('fullFeed',2,M,'o','.up.FullFeed',0),('firstLevelWithGreeks',3,M,'o','.up.FirstLevelWithGreeks',0),('requestMode',4,E,'o','.up.RequestMode')],['u'])
# map entries
def mapentry(parent,fname,num,vtype,vtn):
    p=[m for m in fd.message_type if m.name==parent][0]
    en=p.nested_type.add();en.name=fname[0].upper()+fname[1:]+'Entry';en.options.map_entry=True
    k=en.field.add();k.name='key';k.number=1;k.type=S;k.label=F.LABEL_OPTIONAL
    v=en.field.add();v.name='value';v.number=2;v.type=vtype;v.label=F.LABEL_OPTIONAL
    if vtn:v.type_name=vtn
    f=p.field.add();f.name=fname;f.number=num;f.type=M;f.label=F.LABEL_REPEATED;f.type_name='.up.%s.%s'%(parent,en.name)
msg('MarketInfo',[]);mapentry('MarketInfo','segmentStatus',1,E,'.up.MarketStatus')
msg('FeedResponse',[('type',1,E,'o','.up.Type'),('currentTs',3,I),('marketInfo',4,M,'o','.up.MarketInfo')]);mapentry('FeedResponse','feeds',2,M,'.up.Feed')
pool=descriptor_pool.DescriptorPool();pool.Add(fd)
cls=lambda n:message_factory.GetMessageClass(pool.FindMessageTypeByName('up.'+n))
FR=cls('FeedResponse')
out={}
# 1 market_info
m=FR();m.type=2;m.currentTs=1732775008661;m.marketInfo.segmentStatus['NSE_EQ']=2;m.marketInfo.segmentStatus['NSE_INDEX']=3
out['market_info']=m.SerializeToString().hex()
# 2 ltpc live feed (+ unknown field iep=5) ; proto3 type live_feed=1
m=FR();m.type=1;m.currentTs=1740729566039;f=m.feeds['NSE_FO|45450'];f.ltpc.ltp=219.3;f.ltpc.ltt=1740729552723;f.ltpc.ltq=75;f.ltpc.cp=494.05;f.ltpc.iep=1317.2
f=m.feeds['NSE_EQ|INE848E01016'];f.ltpc.ltp=101.5;f.ltpc.ltt=1740729552000;f.ltpc.ltq=10;f.ltpc.cp=100.0
out['ltpc']=m.SerializeToString().hex()
# 3 full feed with 5-level depth, ohlc, oi, volume (+unknown casEligible=20)
m=FR();m.type=1;m.currentTs=1740727891739;f=m.feeds['NSE_FO|45450'];ff=f.fullFeed.marketFF
ff.ltpc.ltp=213.75;ff.ltpc.ltt=1740727891235;ff.ltpc.ltq=150;ff.ltpc.cp=494.05
for bq,bp,aq,ap in [(75,213.45,525,213.9),(225,213.3,150,213.95),(150,213.25,75,214),(150,213.2,225,214.05),(225,213.1,75,214.1)]:
    q=ff.marketLevel.bidAskQuote.add();q.bidQ=bq;q.bidP=bp;q.askQ=aq;q.askP=ap
for iv,o,h,l,c,v,t in [('1d',400,400,208.7,213.75,779400,1740681000000),('I1',210,212.8,208.7,212.15,8475,1740727800000)]:
    x=ff.marketOHLC.ohlc.add();x.interval=iv;x.open=o;x.high=h;x.low=l;x.close=c;x.vol=v;x.ts=t
ff.atp=272.9;ff.vtt=779625;ff.oi=210000;ff.iv=0.131378173828125;ff.tbq=46050;ff.tsq=41850;ff.casEligible=True
ff.optionGreeks.delta=0.4952;ff.optionGreeks.theta=-8.4067;ff.optionGreeks.gamma=0.0007;ff.optionGreeks.vega=16.769;ff.optionGreeks.rho=3.8673
f.requestMode=1
out['full']=m.SerializeToString().hex()
# 4 index full feed (NSE_INDEX)
m=FR();m.type=1;m.currentTs=1740729000000;f=m.feeds['NSE_INDEX|Nifty Bank'];i=f.fullFeed.indexFF;i.ltpc.ltp=52000.5;i.ltpc.ltt=1740728999000;i.ltpc.cp=51800.25
x=i.marketOHLC.ohlc.add();x.interval='1d';x.open=51900;x.high=52100;x.low=51850;x.close=52000.5;x.ts=1740681000000
out['index']=m.SerializeToString().hex()
# 5 first level with greeks
m=FR();m.type=1;m.currentTs=1740729389592;f=m.feeds['NSE_FO|45450'].firstLevelWithGreeks;f.ltpc.ltp=225.7;f.ltpc.ltt=1740729368660;f.ltpc.ltq=75;f.ltpc.cp=494.05
f.firstDepth.bidQ=75;f.firstDepth.bidP=225.4;f.firstDepth.askQ=150;f.firstDepth.askP=225.7;f.vtt=919725;f.oi=256800;f.iv=0.1334381103515625;f.optionGreeks.delta=0.5078
out['greeks']=m.SerializeToString().hex()
# 6 invalid price (ltp=0) must be dropped ; 7 truncated frame must throw
m=FR();m.type=1;m.currentTs=1740729566039;f=m.feeds['NSE_EQ|INE000A01010'];f.ltpc.ltp=0;f.ltpc.cp=10
out['zero_ltp']=m.SerializeToString().hex()
out['truncated']=bytes.fromhex(out['full'])[:60].hex()
open('src/fixtures.js','w').write('export default '+json.dumps(out,indent=1)+';\n')
print({k:len(v)//2 for k,v in out.items()})
