#!/usr/bin/env python3
"""全球新闻与热榜采集器（合并版）：单次执行，输出 UTF-8 JSON，无定时任务。

Python 3.10+ 标准库即可运行 —— 无需 pip 安装任何第三方库。
地理目录、发布的媒体源与来源溯源信息以压缩 JSON 内嵌在单文件中，不会落盘执行。

本脚本合并了两套采集器：
  1) 完整全球采集器：GeoNames 4117 个国家/admin1 目标、8942 个源定义、
     多语言搜索、地区媒体与本地搜索、Google/Bing Trends、 DailyHotApi/60s 热榜等；
  2) global_news_crawler：公共 RSS 网关降级、87 个精选省/州级源、
     18 个资讯平台热榜（微博/今日头条/知乎/抖音等）、GDELT 多语言事件库、
     GitHub 聚合新闻，以及去重后的 articles 输出。

输出中的 data 是跨源去重后的主数据数组（含 news 与 leaderboard 观测，
每条都带 country / province / region 三级地理标签）；news / leaderboards 的
原始观测不再单独输出。

输出为单个 JSON 文档，直接打印到控制台（stdout），不生成任何文件：
  { "code": 200, "message": "success", "total": N,
    "generate_time": "...", "data": [去重后的文章...] }
data 每条记录都是扁平标量：sources 数组拼成 " | " 字符串，时间字段统一为
"YYYY-MM-DD HH:MM:SS"，可直接对应 MySQL 表列。

运行示例：
  python global_news_merged.py                            # 全量（最全）
  python global_news_merged.py --profile expanded         # 43 国 + 46 个省州目标
  python global_news_merged.py --countries CN,RU,VN --no-regions
  python global_news_merged.py --source bbc-world --news-only --max-items 5

进度信息走 stderr，stdout 只有最终 JSON 文档，可直接重定向或接管道。
定时调度请在脚本外部设置，本脚本不安装任何调度器或服务。
"""
from __future__ import annotations
import base64
import csv
import io
import sys
import zlib
import math
import json
from pathlib import Path

SCHEMA_VERSION = '1.0'
BUILD_VERSION = 'merged-json-2.0'
EMBEDDED_DATA_MANIFEST = {'countryInfo.txt': {'sha256': '79f8f59ea01cbb40438bf1856dd6c2ff201f03f8fc72d0530b2646aaf603ef04', 'bytes': 32112}, 'admin1CodesASCII.txt': {'sha256': '2e4867f5397acb056ea26377601b57af37cb4c81399770225018e9e439e91ad3', 'bytes': 151571}, 'query_aliases.csv': {'sha256': 'cdbe4eb2a057beae31b639f011868370cbdbd2dc459e96a8264c2069ad0dfc85', 'bytes': 1281}, 'regional_sources.csv': {'sha256': '61b32474285c105067609a311fa12fbe09308b5e19ead86e02e831c6d15fdd52', 'bytes': 7924}, 'provenance.csv': {'sha256': '052c86964865f87d0bab02b74cfb2627b2ef2e9e725342f95f1c637f24d05d8b', 'bytes': 365}}
ORIGINAL_MODULE_SHA256 = {'geography.py': 'c23724d4fa2a8a214ab9f597cd6d7530f318f4a18c623f2dd3f25f9dbeae3e5f', 'regional_sources.py': 'bf8c17a5c69c92198a481164a494d1f82c74153dbd15713ea804431d2fc5830d', 'adapters.py': '6f44c046d2164a608eff6c91a911b9b954eb1e5c0a2b26564b88c7e596be7000', 'collect_news.py': 'b60085a2bbc81463116f50923c3bad8409dfc2ff3018f9dcd958c3794a3a39ef'}
_EMBEDDED_B85 = (
    'c-qvx-EQMbmM-`zLe;_9drwo|;y+nHqqZd5vaKIGCE1yFW%U6i(GpV<>CGQI?XCvq=3Jf!=!>43gPB3&pi#gyFqo^k%W5=w9%G(l'
    '*0)xWqGY?edZusA&TTQsh+qUGR;*b6@z=kYCq<m6&*$-da+H6~fAOovFMiqh%YWs+&+#wi|3+7;caue!{R$6W7i&ycVI#S}kLFRZ'
    'X`D|k8>&sZF2crrk~VTGaUDl_xM=jFc)3WnjVNn;*Xw+D#I?ELch~*z@Hh>#FntUcN9y(M#wN;gYN4?RAHsMM#<^-C3Nus)9)oBT'
    '%r;?T6{aEga+T)~*{^>5F?&eEV3DoDFwc&bNwVC8NAqO+<9t5<^*Vh1%ZH1H=d0)Dg?%v@twQ(oKlQ&pMcwv)Ty6d`jCZ3TedLeg'
    'u72t_@^Jf*q(K^Oo*P*n#EXo-w4Y>;N!11F!7@zZU>jyfPf5C<-eehfz-Z~MA6w>+E$_##>!x~l6EAPlYntmMOCFOSKj#PkcJnf6'
    'd_M`(Srjy=?Zz;P^DqvVY4StkDauz3)$IAA@s|zHZrLr<Y{W@plf=s~ZG>NGM6)9v-BIIvOwTB!-*m$t(vI_Jvk9|z-(@tOf~>KK'
    'vMkxqOf{0Yp|={B^E{c++wpBjwXPOv8pd->)_V}tZp6hFRcVs*FioR8;mHlskb0drqIkY37SvD_Gk{r!?rM!$I1h>}1aw7dW4>#q'
    'toA@}r2HVJdNtUQg3sEk(LEgN#;nL2LF18TIfxko19~kDQ}qr8Uut5%@n5OW(vKRamyKUFPJ=W-sdY*N+4x@nl}=q-F6n#ngxAJ#'
    '5J%aH^TQwN9Wag>y&k=xSA=Pth0l!#f|SKuuaJz4MsGta><3gfj~W*zRQV!I|4mh^)~%z)`H)_4o^7zg8$%k&f8$&J)giWN2ydv3'
    'Y4I3r3Tj}HY&JpqRtxPS%hO;JRfT>ydjGx7QKQ?Z_jZ$HjSpbJe*fL0@TqYZ1}OIW<usdli3aW|GkKyfBnXR}g6$SE?OJ1%JcW;8'
    'sx`7?8|D!$`vw8%g66MxRUyLtxzrke?nqsn?B20ArRekdaF_YUbSY#M#z#-lI(i5fQE-%`%O7#~BYnhw!ixHH=dAqsvwFS5-sPHU'
    'WY61KvUvk_({!nh(x(*LqY8JTt4n_N<3mE2>qorvN6U1N9)e}~=XRxByxbwiZ1-s}&m(GN(<o?r;x6$X@^9*g?mPOwr6d2o#TtVk'
    'UKZ3k(CeRBrH+CBeLEvN<)+xijqf&P$G+ns&lotXhmGtZS%*N)gknpIf%Zrm{zYT<%!PNmLiP{_YXW+q7s{6i;Q%<I){=R!3BUWZ'
    'm(vqNTo6-BPf2qV=7hN#4{5XwXd}*pCBK%po2Fy>yC#F#EDax{0C2-g@8A^?0TKwIteEY;#nc^Vk2E^^cOLtbufg_VgH;q}&Gr~g'
    'V-P0~vb&Vq*lyh0>5?|YC=ULedqQ9PIj0|!f19IX8>Z3xbABH^WS?_IQc@y#i1J|bId2n@_C56{`?;~+5*E5j9*PYQFiN9`)XmR%'
    'zFE+{!XltZcXuONo>Xr|`zNXsLAGh2MB_9`w?V%DY#c7bub=a3-F(i~0*~nZaTqOEv!qDr@yX9cM7t6-eo8&(7UT9Y^>;)+Eu)1L'
    '{l$wUO@k^ypwhSrX$$$BTaNcR_YA*f(aWws=SRT;i81{YY4SNYU5Bb2|MHhKvVZmcuYc7({^5W4{`2R>Uz>mP!+-dk&*>Fr%hGMf'
    'rWzCNbd2F`pHQ7K{kR^z7I%uYZl}Slak7olAje0wXGP<970e=Z!SkrMx^C;HZuyiqL1#i#r%ySK(p9kiocpf+IsYa8Yw$013Z1e4'
    'rYRTdQjj*=C)$0Wg|W7Zv?BeS)92Z?`#GPqwaX!Q@RZ(r+M^-Dck|u-as?nHI{9<n4`u~Tx?{O^i#lbQo@ME}UUuppRYp}E>Xj*g'
    'bssd_r`kiN6)#BSYkZL9n+{c-4z=z`J0EM)3+<|}UEgs(s0-~W`eD#Cw7Zz0Jfb=0W!nkTS+SrIp5#O)C9C*58Z*nH#(c|Y(HM=|'
    '=+5$U{;7*GVxr)4{ug@Fz^vk57&p;|X}g3W90C6JIW==mRUHTLaf3#eMa19$)O8aOWlg}Zw+#9*4cjVPir#7o19;y2<qks5n+ilM'
    '1`%}OoV#G!7(?#DfGQ0-7=L^>?lv<TO7wt$Bc`k2xfbOarsdm!3;|9o#Q_x`gloLg7GOZby9TqLwQvL2GhK9j*w=bvZFr)MC)%ez'
    'w>|`T(of6AoZ>FshTQrsVcbW6fZ=<Xdb8y@E)p{HTNK9tq)3{s^;Y{UjGb%w9t~gb1XJF=)26a82<x<amzZx1+a(Wuf`K0pVTq~M'
    '4NDp{X-T$PrZ3=m6eK85v(SGE;unmMWyusj<W0QDq|x<UD&9TTMs4kmz^%tkegKG3MPhj<b;}?Yq(oF;?NWo(3jU)4f-H`LpZC$F'
    '<It*eO*M04j2$4>G?2pBDHQ!V?-XI25OWr#Slx!}IG&I7V|%o!T@MQo?@v*Y#`7x7=&LYCKVcMq`spVc$ltV^cfb9$j3%f5x}}*|'
    '*Suq3QAfG92(|lEThct4o?}}cb*?+mI+xn@t#);*b!4z7m^Mta4jhJYU@T9Y-6Ys1)ZeRMnKbZ2!{GZshAo3GmtFLdzTkSY5A2So'
    'Cj6HQ-hIbKJ%IQ`%eGpM?;%9ywMsyrQmfbWLz9UV{eeXQsNF<ij6w5E&!(aAjh3f7W(nx|9u~%$e+_8FiMOZPD%DnnmTfTLo}ud)'
    'i!<%`L_53ICVj1Yr=3r=$+<Q-=MJF@*AvX2BT!xOEZFX1B4)5rxQ^!#Bh8bj1NoJsQlNTmR2==So?$?!A*1EGmR+Kqk5sioKekC-'
    'Y_|b9#f;jzqy_&aB+N@YkItJw%X2-uL^@AY@FM|Sk5CkmURav00A{>twm)hQ!GjiN1Q?8CTmx%>+xrAu(Z)()WY}iTN%2{P7Kqje'
    'X-}bQIwKgvaq*cl{9pHm|1V72YwDhwdqH!j=L*Z&f^;66XwY$V59|JOetJ$_ASB<uJHcQB(Ol5qOPJ1r=nGIxCs@;HdW41fn`z<u'
    'zEfhF7t|b~n=xR)_kl0&8Z|U~*Vsd|!Hbp_8gP&8(T6w{?imv9(Z<&pk`9eV=lqQN<5H6yLWZ3ri<N-pEKFa*W%9@?c@m_-m+%qb'
    'tm{}4Ch&xBtMS3Kb$~c&6xSdDJhwJDyHS~C1fI=KTg&iE<qX$#TJ)APg^{^ev=4N~*bHnMIliNfFIXfrOPw@YEW<o`im?cEYzu~C'
    'm<l##Gn7BrkSqreYctj9?9CLxCfYCwd$&Bnp)uak>49Vd%y)X|LcH7r#5S+!?W+JEN$Y^|r0&{S9ezoq%m{8f$F#<$T#V_M*GpnX'
    '%^ow9>W1F(0mH+gc0S_f2}C+412m7$<1XARqhgBzD6%ZvWY~&qohc;W(p|5F)LFPst{HE&O$((%BvFcALK<km@LC4bC4?wO18s1v'
    'NVg7cHl0%%Tn~8p`UXfnT@y?+P6J@;OQJ_<YKmo2067pHf~8}%Xr1G`d9Rugf%NH;Qm3@CiKsRVN6|;rgHvsbiACcc(=aDm=R)h9'
    'Y29;e+S7&u?geI`H^#ESd|aa!n`OXwbCTTSqSGK^JRHk3O;9Q_97|Ljfk1c!KJee1ilvrQPkLIK&<MMx!CSr13FAv%E&`aeQaWd2'
    'Aa4)w4yahAK@`if++wmBAZP`fPPuevE7W3|H3m%ju0r0wt98Wu8~XkA4??bX&akZ!#j0pk!&kdU=NyoA&KQwWw>%j|ydXNPNA&bE'
    'V4QEF3l`A})QfTkA}sXU4A|~&2F|sVSCeToU3#Yx#W4QJ?Og!+MnK#&`JEBqFvjOzC25{CM+p!D;RDCuCOujaPBrOY4kz8;HF<#v'
    '_iY_$hbElnnc!f=^ht*%yfYwF;$ZbpJHR~=@qmN_h&9}V+h?GD+8rJ->jw4Mv#>}R0W2T(px^deZ=#|5l=lYDa@Ahcq4qjM0+<&1'
    '&#OO7w@hoF1>0zogRiqqK$mToJJAfwak!6dXlo?u<)?<UDD;YfxuxF{*$lOZT<BlZvQ_&S+A;mKfblz@c%2hp$9QKEq>Tv?Dvb`!'
    '@Dp|l+SWiuIgV+Tr05JA$f&*%1I&K<sr>kQR|M*}S+g_J(4i6bS&$o`j&Hd?L_l^ffq=j`@RTH*h(~-<%+nAM=zF}vb;I^_4+IGl'
    'bF&0BJ5`04r$JZT2Q_)A{ak3lGYDFPP#D4C)rm&L8k1>STaeBNz}*Bx&I8mTUN?fYQb6GZ)1OC0#{1MHm<23CF~Ktt648xvf_^?A'
    '*=*l0DFq=DVo)~399bpaA7dUs90M}=E)8Cy4PUc}i6Ww1bsy}lp&K5N=h(jF(^FKTu^NZqOG;*hX~TWKl<8NZ)9HhmQqdS7X}@oo'
    ')RD<pqahLEwa4^p?^L^?LAor5X9A1@nhpJC3>^^V0t$5$WEp5O-Sk0VS}n6>R=Xqi&&lELXjF_LUQ19(jJK;sgZ8k_6i^AKj_+0l'
    'GsM$Xw0&3=*yv5HG1n*3-Y7vaSJg(#Vw0x@v+4Gm3vuzn0Ax7$Zm`3${b8560g()bitm!*G0YXQhR#7EQ1T};!tA3<B3}9_3scH}'
    'w4)PlQhW*s&CW-jSr8Rnyfe?9n6>N$vqY)_absy2wnMXPl&I_pb*~6g3$SKH81BaGqn6_rJU_7>RQ2wocGuQ0;M6EE^kB?563c@3'
    '@ql)4T4zz5t(hWba?fvh1f10-{tWCss)|E@K(z5D1dmycWHpqIY+@nNd-MgEaDv?{+QX;Xb(<(XZE(Y#xkG2@hp8Oi%fe0c67qGM'
    'JTRAQ_}I5Bx*8>yKchM7+|^f6OW%F}od(v9=wTWaT7JE$HvELvx>U7`>Cy2bzN4`QLcPp$!eSs{J+QXan(o;2e+i~wL%Z!-d%&o_'
    'B$WD-LS&upN$>2UKNya##*^vIr`zAsD7<?7@zd?yZ+~d~`ule?DdUI#(BRMLwm}WiZ-gN<Y~ucW;12#0f|YK!k8PcX28nJmC$6^Q'
    '96l1SQh_FLsKde=EQR^}&ti`V6?eNr3)+@zmb(%}E8WXu#RY+VKMuFaJSE&WZ;ZnSf(S}L0l5kr-6RIz+9$YL1zEt765A3A(eO;e'
    'a!X=h4w>X}ZD%gI$y&c$wNEyQ7TCnvIxn>KQp=vSO@UVvi~*uSE1YVR36TpBFc2ki-P5`~4e|%-{wXH%ltl`ZqV?PjW3ZNu_Pwy('
    '<u?d<T|^i<!v}cUwod50T!3>BknLKJ%^d+r9mtm4$0ZXLOm0t)waGE)80uTMlziZ~d)WiQPV<A_y)%Zu`7cCYY<R(eq-DC2b_vrh'
    'd$c_0QHe*<qaMa;Lr~RYTDN6^S)+dT+UOGXM~%-JICDrvLFG?qWlo-={6$pSOo4zbBW{cF11(5=HRFf*3N?4FTlzcV0Al>np))PY'
    '@tbaey=>a8EhhBOr`q702z?D=3F;70mfiCkV0Fqz;`}j5pJ`Zvj6Ur)*e1k$B*j`d3xkP0V&QZ^Z8<Q}A=zi|2Id_1p3B_IU<@L^'
    'Hv;7+L_RMq;Bg(zcRymG?KGkE{zt-vEa?J<)=ke-LWnsb(or2lIo@tp>-M#6gm)6l+%nX{8eseeSZ)SBnf_K0CVLXZdBpM`niC&n'
    'rS1bUgUsYTe!hWZ>8g@dIq$3-qIA%R=@F3&lpq_rY~NiXHoHUY3Lu;LF4%@?0vhu+fcBGmV!5`(-|2fUZ7tRCZVy+&ZZ9Ih!XOVZ'
    '$ixF-7pHX~aM$~Qbtx2fcZ9D8YDV`N3Rfbo3!^VlOpxu{zT-Pg)3*p*>{cc5oI}4cqHXQA;Po4CqnO3@&fB}v%c@D+`g0L#Peq|E'
    'a^h*08pM@4QJcKs4cb~~3L$v^P8*K2Ht_*h8gat?9>n7PD{NplC1udP1c+ebuyOERvPrfx&}E%undHm}(x?OP*|c<R$1KUSd4d|d'
    'sdL}%F=h_pQ)20Lyyc_|YV4{F>h$J>J3&*|9fJ!41a>Fr1QDc-F-uShgc=t~7P6!S<7N|(`4xvUPf@um9S14ja^9qj(2cPOu^a+;'
    'Oa}E~#4@`s;ehUS2fzvN#T^UI&Vom#XQ*8!MTkZ>U87ZPtOW}11^|M=t42*Q(!JUjj8GS@K__E>cL)&mYD>I9)f?6ZPzrZMLN#u}'
    '6rg)WEOEfJC$(T3#7{dV^gg0A4dO{QFBS>F*Lw?d5owH<LL}ol<z@(caLwXE^rOp~v|tW7c;h2b^;RT?7HDFEY{RL(`w41_y2S8+'
    '4^T{iS++z3O!pJkr$b-Y$G){nqbw%^yV~YYH_tGrIE9w7n>>Oc0-))v9}=YW_0N=yYA-7d1i&Yz20h*MR5xgqb#JdQ%UGtkdwyWr'
    'aTF2#fg$z{Mo~nvvSvf}hUa|&PzmR1if^00-q*%#n%!H7Kj@bU5aKEwB{A*Nmehr~l40lscQ4_5g_dcKmqiGriiZgzfb$#=+p6^8'
    '1r<S&C&b1A77Ss;8x<!6fk*ahVT_?S%rub0X3KR=NL`71rTuBrS3A@33HGaN7C+NG5{l~)e;&loyiIN*k@dD%8em#J(VV{O%3@z0'
    'X8CXPAt5lWp)*588znVAq8{|M&IttOEDbBWazS0Wz)l9};JYu;EGhD+o+8$kB|)^6F)PX7zxaX*bt#Pbj(DPZe4z!YmL;4B7^8cT'
    ';hv1Olc_dg`r()c_;}RE^w7W`w?Q7p+aO&7xjcmNDp-ar*lB_OAU4C-ooZO9&~bmqGg)tH&K5zF#sK_j0y!ZXgtV1aJ;#g-k7+87'
    'hizttDRl{Or!9do;h3->cu|H;2U2LYAQ#)$dPBFyRN<vGoi<CdxD~t?npy*U>G62iN}Yzp=AAS+2Rpdsxu$54jh2PYP})xLstO5G'
    '%U;W8IRd2&|2<rc9+-BE_F|fZGXVrz565?`NCTY;&Fy9xvPhB=QJAt+)6-pM#9hm@nPwJ9ctPErOwiEZhJ=71;SPX8bOg}v=tMg?'
    '(+0QNaI8&7+OVxir;{!=Dy$D^CHQV$1dD`T{h^4Ug~CpVJyZ7#&-d^ZyeWqBS0WPg-F*@7HEAMEUnrU`gW(DA`DBWZ1(p~AyXT4M'
    'Zi5Z2O~9bdGGE<vphH(M7#@hKUE}T1&zZ5cY|}*p6+e4IBYx5&wCM3S<8Jv3$yzsv@IKmnb(Rd$BBWmXP*(8Zhf5R(2!PhY@_BFU'
    'PkNPb#&%idLPJlC#rZ(H;*Id+4BvjnLSteC&xIKz!o4vGRsj@eC!1zFhzju5Q0%Y<%@i#+_k}3=VY_C~!0YJE-e_AW;fd(hEv(k#'
    'I{?9u<qRhnL{KCKy1{p8l&2v;G23!KbOJGasOhxaom?23;R)o9qhNgxG*e3If}lyLh8oSIrM50&x;F7%A}d*M3?y`{0sB$w6AS{4'
    'rwdjeiOGW!iZ4<asMsyb1x0T8Ch>Jvsndkupg#ZBdyDU6qRj(sxzWNxOBiqJgjAt!Io7VGT8~*6H4;<w?F=IUVG8c@Rg^sNs$49h'
    'tkIqYGp3P<Z!uinw=E))So6<A0!=H#&YdVtxvjS_W3Ywfltv-h;uoVc1-iyBKAA`tR^HJd_D?WW#E4EV)qtIzLmfEc$z;V~ej3F>'
    'SDb~LEQ;3=zo7;EWjmI$<NWTUgWdg4Dk1Nq=IObXJ@PL!n*c$en$ac5>ItLpQ|i+xZ)o6Q`Ht8C2znoxPB(xyhy~Gs#+kIa|AKOR'
    'vSz<R-lrED@(mhNMn>EOZ5*eAzM}W|F4(O1^{<mWh{eprVB-R!-%104`!y=<7AzB4r{^C&H1xZ>dJ4_=0ZFc9=}M$~O54UMwEi}%'
    '0&q8s=GgR@g1QPe(K@0}aM`$p5EM$uS8fkbqvPvuLnyU6)aI+T_K?KdbMT<8lT0f%k@l2?TD(rR^}~{PY2B|zgiz<{_>!eGl)@b>'
    'u6M&RP10-?JjN`_^<fp^w@Ry*`(%IfCeoZcreNT5&ms$3chE!&v~?Sd1GocYbO0MSP$b`hC;|B%5V4B}1^$SvgSf{n+fMfZ@LdXq'
    'mgIf<pv_Wko?!W^wQII$c7Y7UCV}WHBCgJ-8ZG5vS36;>+M{mu+8sujl<J6tmWE;wu^}VNWekT{0~h`GP2DWDPEdjE%Vl`Z%HA1e'
    '?|N(p&}!Mt1r3Ei=C;uq1pgj3tm}Sds;0a^s1r%NKxYig@-Ui?Pt--Lnw(;d7wmx5Vsn<pFMs;!cR&47U4N>sWyVkC14;DG$1PYy'
    '{MGlr=`DZzoAc<mzZs{$1;yO@O*?=d=ZD{Y|2->pg67L_f75FEzx``nlgHK5cJnM~t}dFlUz*SFmBG{UhBE#{-CtM5=s$F2ukKF2'
    ')$3^UXZ$V~yozld({#?b1}gR5_?YdeC`GuYmxdx1hD}>9Owwftt2UFlI0BW5d&S!hiAGCVA#t<Ej1F6dskoQk2}~Xs?$H+bKfIpl'
    'l3BEgGKd>}Wm^S<xKd#YtLPrI?*m#1kW;@&8?OVguh3wcL3^^z20cTu?Nas?Jp#nu^(lZ9tGoxW4CDE#L7XUa>fPWujIo4$UHApx'
    'W`O{sz2*IZGPAxxe($@#^SvL;eW*U=9a?9x`edx^p7_(5P{N+r>w^&%dwz_1<0^y=Ff_Vg=UDG*l#JYRxev^LVOdS+dH;WbG~p=v'
    'p8)4-+`RsHd&j`mZ<b>GlQRhEZ<@CNuiw>*adz|UqJK4^2gn5&N~L3ZJ{Vomb5V2tfcAL3wA+f!j?;U#O*KqMi2-{=C-lyM2_VSf'
    'yA@AMdp=KDg6@lmljg)S+>&@-u22|apKuW=viGN-nxz%k?<8GUx+<j~eRWd-(67tIa;61qEey5%Nti~q!4%U6DE6q6v@`e4JItRV'
    '1y%nn4K_K}KrQJU*^s&DMoB6xVHI$`n>!PTzV}Jj8#?A;mqItrp@@uf)=U%5)NKg#6gD1U%?^0%C^g_U8!CEbQ~=)@I&~X0Y=>b?'
    '7VPG5mwMCqV!grs)EkJb%Q9#ID5W^F`9pj;z?nCNK#BT-_zMhjX}@NQ+9PViFKOE47S(_#f=z%$Zm2zvKXj;V<27x}_w=XT-}Bd+'
    '7KpqFOBi7*(gST~f|%{yu+%69CEZQpV4X4vZhMfb=r+uDj8ZfU>%-otF8Q{qUAeX$(<)`kkC;-|Wij|<q)i4ecj<jp>>QYr9;D37'
    'G4dU8bKxc_9-yuZvMg*)!<6;#F7zFiCGv)U-3UVAjr|T?34_C=Ik*1-pYlOj>YVi1t~`K;Td-+V;}I2$V9{8>x1n(bENFO4M(e)m'
    'v2B(N%g={9a;q{1pk4Pq6__(yKHEM(N5UrAu=eReP|8!xcLa7IP}=z_j582MIxD&L7EPh=lqNsR0}7=sd8$)wn`UoZv3JxsGerY!'
    '*a!aZ2r)nlV1ggsR3@KbY*gf{hT2G2Y{32s{B%OMPZ44Fiiqo_&-r7tX2|CEo2AZrne8K1dUHj^PHOaQNz9f@VhR;2#3O)dzN2{w'
    'w*mChRkG2I@@Ems`ONY|H0M?8GDpo1kPL+R3tK9*jQ3bCG-2AbD`86*e$viHTIWuiFazGZ#_opBuyx@F?!gvf=w*-tjoOg5>9C9|'
    'jcAv}8%DH{3;B*Oty5ypTBdhRlywtLSuG3NJv9&?0ihiz3?YlSE|+Pu6Nv#tc{Lr@ve07mZM~ELET0aPRBwyF9`YtF$%o{T^(+S4'
    'jnZQ638J{g*WW6$6TT~+#hiet7_m__bjt_!@@NpfYGa29)9s$n#duGTL?dv^%%I1%FubWNJ;WKU%d>t@5leiR#LGrMfeNRV)LVEx'
    '4AA{bkF#2%My(5;ZM>_&IqS0q=Vc`lVq#<5QZjc&(|-nJYl4sAyD&&gwoV*<=f`kYtFd~l)!f-{thNV|^2S?}p>*RVTL=Bs8SI@*'
    'pn$VW{^CWE!U$#>E{l1z3^otK=(l(k5QSxXl^$jlqdt2MY#$=*_IB$~08t6P2<qp-Oxs33vjD~OA!g}Kwb8j+3NQ*h8$%%i9uarl'
    'GzoI-Rd>NM4QJRIZSdEo=Q>8kEUXT2m1pm<^Jn8dc7ByM&&FDo^71!Wtpc0wbFI_fS<gZ^c{YWE1v&}p<}8RHk_Ls>42tGe8Zn<|'
    'xUNXY{FcL(yfQ91s)J%o3fAV>Fv>ie);cxaQy{EzXdTfiEfHCu$1E2-yGHl0lVaWQT@fz>?4TXmIUYjjlzo$#Oj?^3OIl=93Y5q4'
    'q#XxtRHpN$Uq#WxTV35Jh@_>_$54zfVf1naX}ubda{`j{;}OpsQuGG~PWb<eU>&5aHS}pSVTCL0?S^iY*6>G==A1+1JT4xhU<Hix'
    'CbEnc*i7P$_T>>sk2Yjzv9EgCl=c)hssjsj&V&?5$rGBQ^E4DP>KG#In57Wd&TWe}P^V<MqXRjq&GhC^ji1Cp;`?LgBazA7=IL3V'
    '2<ItL&WhP1BnlGv`~6JLq7h`|a(<#MgC=@r_{6Hg3K<+Qb#?$xxUq8hI;W91&(Z*XG#6o7WWgrfiakGXz`7wevoc~-=zM^!a}};p'
    '!*}08Z@;SncBlnu^BgoFe$g4r!DLKswTnw_(9uqMO5%D>DCT@P0!D?e9`1I&!$2X$aswP-qfL(}*^-rswr{X9ynFoj$I2`pg_9|b'
    'D`F6==Zp=Z(&xK)0r-ZK_;I*dMZ8bBObhCk11}jHm1V+W)DaL5nHhaY1wgYif)Cv+*78u>rW*A5skSV%b*ybST0+EJpaq#WTWML4'
    'YwJvlLoHiq>twAhl89*UNXv-L$N~_4n}T=_?7zgc_>7FYBc=WCOriaUAufF!Tr)3W4u~BTcb$|lT1JExJ~D1x&O`d0swfQ45T=LA'
    'q|pn~ImW<YL&zO?CI>W#@(>su3(>Vp;d?L9JI}C7!sGk{7V!r*5TMi@7BL*8I>B<aVEr?+u@H9CT86tz*(#Me|4_36cdYlc4(A`V'
    'wRmp$KHGQDDwwq4yK%wB=zX@$CYYd(Fj|AL&X_v_)68(iS3*G^f3!~=j_Y`(w<3g{=VMHE1lrH{s-;=$i{296fKbC&TeCfB%Z03Y'
    'I)sG=^{_p}1XYe~j36e!ZJ;C0iPk%xE8I2?pVwakB7=b_giSH2PnClygpKDD#V5jd#D0r!ir7we5fZbgWse%niVcTwR%sf4PVjLK'
    'w>A?9l<)Fj^9(H{{A^7^Q7ldOeE6o8JaV+}R%O1e|BLeG`4kFJ`lY>&ezQ45n)8I+tW4dtO>CguGwr60O=vRQ>5DH2w_cpE^u<7m'
    '5va&s*qHe&+(b~ru#1l0^7N9A`4YZ?ux#_cON2#>y%N9Z%2Y1CAmn`kry;iF;=5oQu<97X){Kqr;TpqkK3G<z68Fm%<@ebLPgzZ3'
    ')#6=5b@;yGHRB6f#ut}k#sf&vUy?4cOxoKmF0e%}mBsAU$7|(Fg2MGh`<`;HNlP<ip|Hn#dbMOf>{NvpG?N!sBL;qaH@=o_Zl}rm'
    'nbn`J$0j6(X*!N;R(*ItJy=}f{hpxaX3f{x{2L`yqK<rFjg6zTy%1XM6TJ1IljZfscVYaDjR8thSZ={`7pT`JASNcMl%lLd6z5Gm'
    'f)aPBgqUyZKl&$H_SD4dbzh8~PNv%QPHDZanVANs((m1Y_;-<_zvp!M{30&a#ILQ^aN>o*9j1atz+}5~9t9Y8_L&`r2%c4IZ|zX)'
    'XRUZ)bumpOAzzobl<9?beW&%=!@7S)F9M&!>#f^i<GWeHo8{FiPPUD!FkUg2!!DXSyhQxUwtc-qb;h3Tgyq@qm}9TE0D9q<2tmM>'
    'e9+dWgdv!F>=X6Z2huk1Dg7}(K8<Dp2=!@@vVpV*Ll~XVdu8Ydz2Lr05q88s<>Z06IoFmT$>0m%mkuX=SRKNmLU-Bn9^$QSlEM>f'
    '2wQlF&Dh4y^9-*t?p)K@_lGsUSy>7}J57iYFZB&TfNF$Z+sA@+;CD6YmME_u<+=E7jKW8tf0k(FBG58mCuKRlQF?K#<JW?J4-NN6'
    'JEo*RI`lC|<1ixO59Hnem5%!u2oII%^~4dah)HHe`PDNq%f!Gh*)Ef%`Lr-xz4D7aTGLAGU(x3K5r~Od$(?sced?1Y+R{DZR$Bsr'
    '{Zb>qGtGzyTJ-*;lqjiAOv0q#P1#~LKqpjW@76#HNU7R?8x^7PaS3;}2lW>^^ErmA`=|aVX1n`0FwM%?ed`LQZEXHYs1_rm+e9t6'
    'YKPq09^Y&*`<XdX0`e9Zlkr3oA=;2-6rff5AE)?U;2(Npzjz9;?aH+jRk^H6vxqEZWu|=Z6YAEnul*kO?SB;POUsc}A3(j_JloI>'
    'c^Ogaf;BE%L^r8KbS$iCOhsA){7!U^Rr)@xsc-$;eb{5Ct^RF=gQ<<riyaCE=-rAc$}P3MKs|jp|C;zXz6)N0^-56Rs7RZWV#8?z'
    'p7ku#CiYR{706h;pdNfm!x;LhcZ^rp>k|1H9{5KIGSTk={|NxX0eS%Ya|@m0y8x>m-sd?H(;-{eGc)JHfXXVNpMw&#L8e6yfd045'
    'RyRq7_K3squ+>usV9tBCLw*SKFo4&Y#c1&aLYP?)1FAb=lomP5blG;+vwX`aN!QH`^>!4IUz$`lN_Wbdgy8$SriDO+n8<tnMHmoB'
    '@rlcaNS1c$a~8S}2tN(F90r4W1%oERR)b<LzVI1`?}M_>5kE7l47stHzhTe@a(U3*VF-HvZnriSsGw2k9xWB1BZgQ00Q|TG^9OLz'
    'gD9M@sBD&pVAO7cMe)Kuri?_4l8oL&2R;D?#|0^+{+5!eD#rjc17fU&UJ~6Zv?@$A2K_d>Hq&G3#Uzaot!W*UmevWdxudfMzH2)>'
    'wraCR-5L}5HnEUJU>e2k*>Ihf(m23LY5;Ym1uC5fA)1LX-7tyM<WXFFb+%!%39%Zj(yDTkLW@%8=gjwF5TF%m)n@+&rE?L8#5lvM'
    '(t=QJFa<<rNxn*8#FT|tQ)Y|9i_qdQO`{Yfg9I3W?HMF&_31cour6qLqGh@EQfOaSka^L*Ng#H|7E9dN6!L9sIfFBNdA=$n_{mMQ'
    'i6fZ&5?&Ndm*+80DN}yHy<ltx(`HS8IGFAU5H~QT(;gu5_gxE`tE++5x!w7Q4d}Il>rdzmRwnL>ui+NKg_iqigEfRif3SF4x>Fp;'
    'sql(gAece(hhJA{ax()%HMr(QdChcC%Y<o?7=?)QIXX4CX=7Tj7<xcfIfKGDf~ALJ5kJTNA}$ArkZwF4j0&6#ZtDHG*`pOUj~En;'
    'CB4nyRXf#APGnrT7q@`TTfin;05WWXhMuO;LxOcjE5T=q0bcLyAS}@FjN)}GPp>4GnuA-YTY1wmh$F@JG(FZvC))8H%*Cc7?S!dj'
    'n6(YzH^SoS;ib@Lb2u}MgBe0WSQcU07CY^jB9G(7;f?-hS{62kZH*QiYr=@gCrESIzVPHs8RQHJOATS|X#s8_eWOJgpbzC$KLP`6'
    'dZtwhakuk>X>i}O6dHCViVLfVX?JzS9*LTz-Vb5dY+>8vyJWLSV3yWhMHvlh!S)VNThh90*+wZc-7Zj`rTZuXGm+tO2?CU=z%WfP'
    '`O5$i0D#$D7ZNfSB6AN;@VUUoP+<)(_=8p0QfxzuWs)+(s#`5!4u^1$QQBB<59GG*P;42;Ynf#lQBtc^Vh}*H=`kBRfGoSy-UTZH'
    '`8~u8J8*D-07$l}VUXrxbeTrWBp3e<V(2XW|D$g_`#iBP=dg$2>tTT)E<&3vJA-AA%{g>WOq2`#OCt^s;<?N>nTBh%*d<h;kx<64'
    '$1z?aRsk4l?|!8nANI5@E3F*Ex0ECDkg(zq{#rK1WGrz;vQ@Cz)Z@2&;qM~G?Z{-W8H_ixP21HgOFm;iZqHv;YRB)JHMdMCyqaj-'
    'Km;F8@lL}&f<qi5*aL!g^h-u!7|g?k7(P$d$php!hHXMj4exrtRl&tt)jtjyEtuY$h7sE}AR;G-*lwA`CUUX`<7tA49yHW7n4qB<'
    'V$-y+0r6e1;ot$=V4biJu7q@gXDe}ZrEY$^Ids-DD`&moKtq57!=l|1Z=H-3cH&JFw#Q<hGQ@1KHyg)@z#VZ>TYT6kcy3%hM~x|B'
    '_7E&EUvFC;%xOv@f4fC>kd@CI*XC^!A3+~<0x1tH01=eJN_UQxTNq;`IJa5grWst}$;s~e*P9@SXF<S5GLZd=1k!dq->o`<bu$8W'
    'T`W@wDt-5D@^%|DeQmS|Q-KAguE-w2h#B$PED+3$FU2=WT>u4+XYUlSTja4H0`+XpVFk?h6tLRMsyV!5I|+g$-Ed1lyh69Huq+@u'
    '|DXU7=I29>oEX&1YlDcTO>A^xnYL9%aN0h+rIN4V2KrE&Wx{{M7R4Ja-#`^Sr#@Zr`nY20l3tOpL+Z#71_l-=6&UacZi;?}$IvO%'
    'khJxe=BDB#XPJgy8L(`BKEPDYyIaQxar`mMKym=Y;TZfTCYSGmB8_q(r$$K;tmmsF&qWr^#(%b{6F`=G_BKVeYXr7g7SS`i-Wb)c'
    'O;CSd%(X0DgU#87&)O4vvAGEG#cM>iO)=vc(nJp@V`Z?+NQ`!m3=y>u-*NN21@Er{>-lDdskhl{cEW)efL^vEW9a5k<}s8A4qnSI'
    '5$6=>fQJJ;m@;C3x|3u2<w&vdhV2p=SCW<61G3U~MBk{I79rEle~b6gZO))DmCy-Hg>d`yz9D=DS)Rf0%G1F#Efms?K~g{hWQefM'
    'AfDH%uv3A`JC4FITkpvqhu7L{l`sKA<H(kB-24qTt{dP*&@DIo`HSc=<o$xZyBPwA_;gD?cl(Hv-0D5eKfLUmx7%GjDn5p=yHUda'
    'N2(1!5Q{?%o^w0FQv{k3k<6b$aSG!AV?_Chb&7oM6RP$(qThVQaVFl8EymB<bC76xLHoiJu$AF5M>D<ChIiT>n@=GM!|()@JaYIh'
    '{2DRI#@ABt;=6_|PJ~2qIJGtS6}3i{v*^1PLU^@F*suk1q&L;BCt8Oktx$RoZzoJvOI#TY#WSnj`vuID2F3QFU~2}^{z3ojdS-={'
    'pHYovt?_aR`tY5J*itXxy$G~K%q3Kl@axogZMi1#xi*61V9PjXjpFbQ$oCEl6J5hy@&emJ#!$oHp@7R2ZTU<j(E>0fK84KF3#wqp'
    '2@x}K!@STt=0h|ckC<0T5jpPD-A5LS-yufG-B25{Dh~rbf+EDmT11eNQLv5J((z*yFIEZU;>4P;$i{5>2CEpjGmzVj>cKJ$=UpNF'
    'sI3L}P@%0}v=}-|lQ>!v!%dy(a0CYlOfaH-VFdSe=4tpYd}?%Q!6@>E@aQ&VqX||t7`~7>yq|!M_;j_SDID)z!XIxoV7gaQR-m*;'
    'a5J*8Ua_H%q9v4LqbS&lZ;0b6Cn{fey~@ZCVyk^Z#(ir>(B_G@3bb{qEtozdrkjI65%1Nx0P-fjj6+c=6b^gN5qwH)>}7nHr1!~Y'
    'U3miUR8^*R<cNb^ITZJY;(FJ3M>2so6CY^nrKKN#JP2kR#25U&c_`SAX;yq;=U>xxI3lVGT}Krx0}|{}ZzL+7KzW$Fqt2)Aq|taz'
    'v}h^Du%_YpM#YQLkccrRw-2qZ4NxClvk!6rAK*Y@pK*d%9}aavQ{=KuA!8Eg5=Q6js-G^B8CzP}?_rbCx$=3}U7nZjSUY1952jk9'
    '!7(rqdN7dCw6!B3pvr^m-2%L>rQ3!G={(mlONX;~v%j&G(nB$$k@;Z9hM@VPG$|@t-e{oRKR3}T5nnA1`NVPx?%5^$sQ|PfIruI~'
    'pAg~dGTU&V42vz0AvN<VVF?u2^`J%8n*bXpT0GO@Sj$2Uu3si%4*KjgwsYVD1vt9Ga^;vkxC<YEm-<1z+S1q*%%8GMmv%a0kn|G8'
    '#t*1a6WYDQrN?2l)v<+F6{-nVBO{PYHa?N>XoD{h$RcIohR*5~2+U+jq_38Q#cu#4t4j>|U=!~$h&Z%L8yAMUb2KGU;{by|*X>Pm'
    '&$73c7^0Ug6|aJVycsk#jtXv$Eli1PG!^YIx<h@8D#ts%6C|h(T!5b^YejkC8wmf%l%!#~RRDna<*)<RdyD^$LzEc0=djT@nul)g'
    '5`2vfu?^^`OIB153*x$S-Ubvqg>Ac(kVAHGIoug{INlpfHqo({Lu{9`U?U+0J;!%AfSY!EqO}>QuG$DVF;c<Xu7+S#B*dXy75xCc'
    '4M+5K38+eOILt1u+8noYGfQ~EyYDUdtF|n7qTyNeOAB7yimy)KV?4&D&)&wML;zTWXv?U^vw2lPUgS7V8RP@@@mJ7yPZCHu^>>>+'
    '*@dAq4c4%pbTx??+^M=i==AFLRBiC5SC#wDRkC@m90+OQ<RM3~a@iHZa!O!-xIf$q{nwWG?w$wF)v1PIg|5~q1La=PR&a&=z=jy?'
    'ih0I|BH#l+N@IMcrH4rxW{4d|<gO={@h+vHZkPTnVUWlw9MBDp3MKYRT75;kLPFe4q2&(|3qL##X(hzd74b1w5XLwlp2q0TD%wO3'
    '57ZN;tK(?HQQ%uD1OjpX4qHwzh(4@Py>h^J-dvQ#Vxk{s8u-n5IMaxD)~FTjDS(ODR+~j@Z8is$x74=jla^<6T@Y6~Thr$LMaz~8'
    'ZJW)sV7<|z*;0F62ilfs!(jFmx)a}G7i|8VK7bWFJOtW&7pzs>ckJ=oU<R`;uO$)nh*~z_rBy2C9@eN-!=P^y$^}hrpTDUO$~0Rb'
    'D*P;6@%VVQE3yQbR*e;A1wy|<s2f%{@m-=&PmpGisF*|zfpRh(;^#f56ud&be>I?Y+-(wuCB^}@AcRIe2q6Na`<`t{K&Zh~g^2Fl'
    'O6)l9$q-)Mh{(xupeiEgRRoQ_*m#3-=6E)o)s!sdQta*`GCpkgIr~=KeHlzZt6T?c!2^2~g^po4a|JsE2QRxKaK4K2IZ-&U;h{Z0'
    'Q!#-d-6*$!hxh;k^Y(ky9goDmZ<oTvjMTDIv0-9ti&t=}cYv2*@^@8)X`Ud?Pom=d6l^=hk}nfnomrYuKcugvDz4|MKofptXjaM}'
    'Tdm(XuK!ylgRJ?9sTGMpkxlf-B6`p-W8%QF=n6yti-bO&us?GMb$+yO5P1@0d81~yYqQpd7z)#_LQLbJivzP=jFz$t{N0tBr7LB<'
    'd$qTrpeGJ-D89+|RWN%J{l(Q3qc}w_-gYUds#s!s8blep^%5nEO@_!L1nQ{Z_)rX?ka-P~trC*=sJ517*eby0)l}O)ZP<^=G9eTZ'
    'eFls;t_FxDg!RLtNZUHZ4dI5qJy|QJRd-p)F2MA3C`87V?>meY*l)#R;C%=RElVDGt$)<=<g4~2U^MoE#ctca?Uf*Xi=nyY&@8|~'
    '?0OAK`Wayxig?bai9m`D=9pHI*{WjZKRjb=;+RHM2PC%b+wTVMxVn|t_^>Fz9wM8ZL?in^uloS?FUR2IJCT(hCo9&ua?m^C(4nVN'
    'pz?Eok~=a(nb-gjKD0R?B(V{Wr#kyN#?c>ROe*{I^IcfP(GFi6hcQcmZ0uF83zure&7}KE6l2c<Pi>*!TfcLECq8Y}Mv6v!gj`XQ'
    'F!<V!FVO{{B)&_wA{Fcu^A%C6SuVVk_~EvQXstjIEsrlpN}Xi2-X7>Qfg(p@NCTxpV|0wD`-DkZTF?E!0z+_f9v+|<ITKGpe5V0i'
    'E<BGTaXa*iU9=2@lNnET%0$!C|Fk-ZJK`XGG=w)$BwfQUXMCwNO4Oy{iBcc{(T^dgb1b&u!FHBqqJ7Wi2_zV<UT)~L+vuiQ`3Qq3'
    '8zUOoSR$0ZW15l@HIZvyiR7Hq3JDg^+WL{Ub|QD^@~9Pyt(F(LwvB0DENHW)$J@odHeb<ZA81j$($=#D?d@|dc+|3BrNs#cRnT45'
    'd-qOY=_1=!pV;^t#Be&{9gTRU;Yb@@!dh8up<qNchMdL0Ucq-ya@<BAZbQsXuwX<dbSr{c0mdhkt_N^ZzKleH(0U(#gf^RgvnQw`'
    'Y_M4pPMafRqGhay364VG5QTgf6pM%t!V$gpbFf%(%&!(B3YHs*N*OB;fjuX+mFGC`>2&dKy=8EOkPkTL2G*!V-V<_epC}u0-pl#e'
    '709_@Su=r=M^dwoI)lWA#Rw8++cQ1KDhb?d26|wRo7+WknsgNTsJBd04OGlVfVW+!;2<xDg-Q54Uxhfk5#|nab}|L}wZ%fDitLaf'
    '!c(^<4Yqbi+Dy6_c)T0F%cbxci)8}G9~Uaw$u&Znu+49umV2HcE-`FnSwLzN<7nuWp<}i{)!r^d&^vL%FwV#9M2b$sZWsNYOtk4S'
    'Tvkq|+Q}Fqr7o+=CRqFEmCGWc<I?y~b?btI_&FAIAshz9gWG1=Bj|7@wV*|M6@(Y)rscCTvdi%vsaXj+qhJoB{E_2~0_Hv<&S<zm'
    'y-A+T*Q;a$iHYU2OM>1aih%cOUfhUdI62uF=UYzQoA%egnw*GD2XDbuG`H-rIXQvMBHLo`Ych$#M`1V|d*+nG7*2ZduDw#RSKxj<'
    'A&xqDNPzQeNf*Wuj!yr%)iPM3Y8~+2+5G0)7%OwqLx?^4%>(?tteR+?`qN^sGwuzsH51619MJZBSK8-?F?)(_!;;9<+0>&7b&oS4'
    'CTF#|Vc4FY4TQM-tM8Gfq++k|Zj)p7l}%$8fN7k|vBYt=Ngm|@qQMu!s$b*;B-)WomYBBKmsBR`ARv(E)WiKv&i7PA*+xTOP1@dU'
    'lb!MqdgZKiRhV2*%dnky!4AN)aq>tUJp4I9w_XI$D?S5o2C$V4gLKAs1TI(~qDYWlefcw`TO6{wB_1=}g+3bYV<_lT2bVGw#E=CX'
    'mN$<GFTwr;))BT)u%2FSk%%BzkM(Ehe>&)3w$?a?dCSHL9&8LnBSPE{?ICJJ20)M}9OMNlz$MgojX}uYb()6C(bttYZyuaueX9hF'
    'jjFDSm%=56f&p>Z@S|cSd&~5&v=9`RxjzIfnm~}l@-e;(M5`Mo`)Nl%!ZtxLS=tw5+XKrRkJX_*k3JF{_?q2XCgQ#AahU&e`DCm^'
    'NKn|eoYyGqU9j66!&#E|CSCl>eS##XR7GU*p$uMsPw+n(arA{^j$jPzoNcqwrPvkpK5D(8lE1?yZvt7E%VAM2*#STfCmJTpU=d|2'
    '4tnl79Ff6y;3Hg~kp=m}<nq9W!Qk^5c41HJHuH*tN}7{PI3&_9+h{e>uC3b~1c`C0#PNb^cY=ZDsUM-Cf+j@{_M=U6OH%}cN!>9y'
    'goR`JY&FglJS;jU<2@(v-7!WJj!clHv9=<52p*+Gju^hrp5~z4d$OUxNOgL}#uY?rVE+!1#x&UqSI(Zk(L=a<EK%_o;Mki(h6&LJ'
    '5U>9@nW?ZR)k$I;*N<R}ty#HAU<KIav09u%zik?mVDl)^1}A)&R(WTL4~1jGLahwslRX}W9Bl0((H;b%wMq^K%@QeNvqZBuRZ0Pl'
    '$na^%p?>M@vV*`BiuQLPCJ{_!GqzYn5etV-l>PYnr^3R@(GV>*e#nP1+P9!x#{3*9`g>+#<rrr#%%RfOJ)2{-LkZqu154Si;O%u='
    'H(WL=hG}vu-hKpd^PTOq7_||_CcN~Ns0en;<tX7F?*MW%5J;S4PXQQy>LnuE#T*mFL<2hYg1sMPmR}HKe87t6AYO*-;(^ipslE{Q'
    '<babqEu*2oW2HK~65O@5AuD&ML~Bi9EX@Hir+t{tq-$~N=mybVeEcpE88ij4GO}mh&T_o!9F=_jh6M^Xlxe@)F1OG!t-3Z<cGJGD'
    'L?P2-bm*9mp#dEP6G6!BM&BKOp#>R>%vjt&2`q8ULuvAnFAigB??RRn9T)I#CgLp9Vwu(GM5sEBGCx#twWl~X5<jepIGt4DVy5z7'
    'l{4KP6khq`e-%rZ0Q|4Z5lA^)K1W8#@BelGi+eU}vK&{@!!exqr#MrPwS&`3c$gs`>VVh3?XaaRtt8#4;xgyUL)7i<MxclAM5{O;'
    '{_8<o1WS!=69~e1gOIbD#1ss17pI6g;DVCmyA=*g=4kc=b884zY+WY7)oB;;0H?e}psSyrvCd${XAHjivAGICLCle3OYm^<Ef5d;'
    'DWT=*MW5q2Q|cVPR9~V}ntNPiD;#LYEUYevthrvz)h_>n>f&U^E>OPzPEd?|DSj3P>{cq-E&Ew;Kd>J91Bf!vj{!URg)Cu0qY`CV'
    '@lg4z;Pt*@DiIn9pw2E!a3xZzA%5S01#Vb-Fk6eZNlG+H21Uei#3so$Tk+}^P*SM?$Tx>FENn~DLCs=(I@q%qNAy+N2Brgz;~Vf6'
    'E8!?b8Gu+cQ}}(kz?0KYf(LMTri^(zTP>BDGLc3+?_dM05;NvoIH^o)=i0qv1((CKMPttggCmdtbRjLTJo~VNO%ZQ`nWpIkU7>Dp'
    'ytjhION3V0b3r!<o!QlS7&)9UM|CspH^WT;4~)b{+9D>6&q{;60Jn`*1_6=F#sugIQOK~ADAvVy!6rd)RbHXQ47*lom<lVCsTcu%'
    '7jSu}^kU5up8HFlds>gmPXgZ7Qzkh8ns6Jyc*8WJ9j}>BcfA&y19~<NO|(ntF3g*!W42vKsdtQjbNWU&d~1v7XDxWqf=6`%fz6IG'
    'I6?3O2EE7U2)6H3oFs-p^wpKaH`p{jju0LS8^Sc1@tF#&q)P4^Dm<*M^MOsK<1)UGy&%V%4xRnHcMTY(Q>KuxZ)PlE<zr<_r|{_w'
    '#^{FSag@ScK^zS&!_y)T?j=$;+^*TKU8dymm5Zgqh56%#iL$M@Q$jago;(>(iK(7`<RcZ(5blDAkLsf91J3b6{GXN_%A$K_1^!Pc'
    'UDr@}ZzDe9Sf?Lh-xLQ#69#KOjRvlns{K1in%W%w94WLLzleDAI9Vi6nflneTxK#Y+p7#7^A}V&Ad=s<&&Zyd(>sg-a{-pm)=|Sd'
    '5X5|B-0ln*v1@`2{WWxB9uy=vdEk1D<MQBI{2V=k^D`y>qDO;cmOh6^uqC-})An(eK0op|nBLp)S^z6FiCs&Rt@f~Cc8>6;>q`iE'
    '5x-9Q?8|Yf)L9UUT*I=44I=n%sf2&Q_JJd5!I{8f2TY>Fyo#MGmMH&ef2f@I%&lk`Hhg3b;}oI^TrtsuXlAlIV-Eqeu3;$10luqn'
    'qmvv*VmF4w<E4$uBA4?9Y9W;5fL?~#;xJO}?tG?e4t#4{ercQwA@4O95LOWLUA;kQ7qeAq*x*BajIlIv#H7Vh?|7LO+3Obf^jR_z'
    '-yf*4t|w4q(eEmFVod57@N3d>PLMYIq;+M22uoc9Rq;8ve3urY7Gdv;$7m5Iteg=G0I<%buHmS7MwRQzZqfJNGXdb(UC;`F5UkW8'
    '*ubyvIylh;<Ab}GSy++~(*R!TF?-#(?4bxc(zL1rpRhq)-|hU=-@#n$q^^PN(g_Q)=a)p*AQFO)LP1yH_;dp~1Rv;y^U!W^@>393'
    '31x)QI)c2052@kx0|CjN0N`!m<t6}o%l;m^BS&$G2;hc*>IUaE@w1!CZ~F#;qv%?Oy_49jqV`v2a8I%FXYl>q31W|LxkmzZ-E?<^'
    '$4&Rpn)#+%hF*8Q(ku><&u$={@Ic}5T^NTiMYv%XO&kc4K_hGM!L5b|7wRh5J&x(P0n5r~6XI0GWEQ4!MB$qjoCGCk!h~kisCaKN'
    '4!I%3anobjIeK!wi%N47rOT)$LLVo=Lh(L2tVjvu%u*r#xO~m~Fjl|m)rO|`YG~vPcenB|M*BC2C%^)Rn-BEXqsh^$t`JX@ZW5yE'
    '8f{2XLgl3gqQtMd6us_}S?RoX3Ty8@Wi|R@5nt$*ehLt6-i%m?gD)Ghw{adztiU+o*hIc9C)Vh+V(p4?M*Qm=In@%_)_cd2@iCG>'
    'j@Td(qX5Uhc!p8BiXi3#^@5hh4UXQnL5Gdbu!`a$$O}c7+_2dSNcxtXp6--U3m*&Ayy0b6C}9i!&CqP~hJ6@s`0xeO;=q?^4r-#0'
    'gHsqCz^E5@I1NEq<kKSOb5Vvt9yG3VIXaj5n#xk{>6P(NU7Q91aHZ~i+7Ja)EYJ<KLj)rsCuPO(k%sXj#C&`VHSW||=WULOZ}>nR'
    'hVGlKk|BA*CNSaSi!mT<V$z;8)Y0a<RK_9j@kTVryCfRCr3G_)!VS_a!uS3*+_JKPDExpA1oGw7Ki4(A$_3{+M75e?%dI3Nw=93P'
    '<%m)3k_}RC!7|{7bpq@Y7d!*7k=Q21;w53nKZ{L;Ew|L*J?DQyoxCTb<d?S~nN<@C^6CyRalu1OPD|~L9A<|=3ZYV75r^XYFjH}8'
    '9$Zr|<&ik|>W-Cn%o4wCqs&giFw~ASW&!TnS{}oDIM1{!(;h<&Hk7_?`WWB4k1!@D8m#kC8@06o>zLsIa0kB|o)qr43Y<GAGCq^q'
    'wGBs?i6;`Lk`cXZQSoEl1>s$n3!?RA;a1xuFWRPv>5n@0tmRnE9#MvXKQVS6vIdkoH~gsV%kMrS?}TLllp=I-7j0+349*c}gu@|f'
    'F@0fUbR5IxR%ds-JfUiDSEJEOHWFvNqIsy<4B?(N46+9f-&T?<v2y35jj#|P{PRHG+*WFMv1Y3Ic<!|FtW1^D=nY@5PBEGPnR@wo'
    '0lj<~EyJe$$u!?q%kyFNBZz>2te^lzqGsycXvcXZ8q@m8SL~-!n%yxfXAXSyj)=3_#_7Lots&h}p@u)lzt9@L2o~EY*1O3f%-WOg'
    '`T0@)HUGu08oy{CAF(7pAUfcp*hJs{XG8!V2;f&wgW5y0WkS|O-$Ye`-O>dsF3KzN!S-@K9IS)J5U1DzKi1PGk>olpMlJ`HPdpFc'
    'yjEV3kI+q=Z}54eG&o5uK_zq?WyK}1#l(vQ%A8HmxCu8vcCVkH4ovX5j>jjL1vHdd^CVt!2&w0{pWy&L+wiI03Ac5<-8R~r#s@?_'
    'iC^6knGO3LE^GroWXSEWf@q77lZW>NfA9q5;wDFr45I2{_y(+qITJHQTmBbRsuENHheLA#grzUOz)@gTPf-zK`lSerN4~J_vAR&E'
    'Z>st_yCXD?R{>&4)siUW;0>oopq%c483Nm=i%u94mMxqMAKD<IQEPk*Xz<pJD};Ms-@x~tqdr83Tpt3LV7<cHE3Y{A7v5sX$10o9'
    'E)v3OxAu;=p7EhDEl27Zyj4Oh6W3EH<2q6XRMAzCGNWH!bsdp#Ea{ui)}(o~4r&RM0N=>1I4UF9T_xX@e9$0i@xo1436y{U3MH_+'
    'jG}FtyzH*XhnFwsgV;ge)0Oz-R!J&lnCeR)A{-=3JXRMSVbN6^5Qq<g<%*}jN>B;AWf=0Mi0)Iw9GaxOA|Jv`euL!W#p;4wDE_&1'
    '<OUB>7VNG##u0)De!Ge1#G`Y+cPW%1N=@FuWf;8rC6wX#O*M`>LcTq{d|^Y2GC?JLsIIv_0{4dOnW-*1B-Ms`dyCKJ*_Ma&NP<f!'
    'IEEOww@RMU>O#4?-cq?9A1?3$sd9NmJ~S|#@A3&S&%tbWrF;Vc*g4<f=e$bg!ntY<Fb5lKpE;14x>7#k@yge?*cKnb%hZK)J=L};'
    ';VU;%T_sQg8c!~P)2oBUawWmKR01X3mMWoh24Whm<TblAm$PIXA^Gal@IdESUUiG8W=9|aRtcjbjjG5<DkWv)YoUlb4xZNpW>Gyw'
    'l!A-%T)2$EjtXD072;j)Qc?ze>G7N>OJ>#+Hu&V5)jJQNZ6fYOYPwY+IXq*(;@&f<=SV%LDiai&!)o<MQp=TEb}h!k^Fgh>M^ej^'
    'T2@))B3Z=;we}uyEyI*rW?4i9#@erU@K9=6QqzZ3=OSTAT9x1uruq(sk#trpf?5J4OvV!DM~KyJv-qI1NuD6^x=J_z^ucXaZdb`?'
    'bR93A8@*JNtowIWsah4YEObWn!G5|bQ7i6<&l$T;Kkuij5>;`Fz0P2EeS+q9sVcWt)G0$qNaOW%RiakhRcDT$h$GU$o85X*ujEqH'
    'C)UzciCS@AKI=mP1$ugLQ<d3OV7mwI?IZ$?Tu)aeYQ=T&sURAg=zK&HdVOD&tW`6rIBnAPy_>2`t%Aw6ZE;wGhW*>BT&<EN-%I#4'
    'Ed`*5_f^TbJ>cEHgRP>`rI+T<hj*T1yG(=(1Z73DZ~u^1xyOiawO>}3vH+aTEXW|=Q`v|2T-=c2gdKWcqBL0(h}9dY9v(JhN<D{<'
    'XZ`l~-~OS>ru%ugUs!!A&~~x@_7B;vY_Sfr{j#={#X+D&n$`>BzE;{aEepY2xHw4AsMg258!72YNrYw!Uskma<2F1f>`P&oe6H5X'
    'qCO=2;PCCXOc7YSDN(;*HOi~x%d|k<e6yhe+qI6{gVt?K%20@AVq`%^lvk^TgUTcu%ksI15o)Boa<;|UAU19w&d3_aFR-K8yWxVi'
    '6a?=Yrr{&D$SUDLJ+4bbI=8<J@+^Uxv!3=4*4me1;6&4H@Q5w4N}zz#k^(pjCtMQIwU*xQ-EcwGAYvmXIqk{2D`%^5fsI>&Q?=xm'
    'v(%WltXD~)+bXY|En|Z1Wg0vd*mlY*XJaHTnaUl|$_^S6kbbqKZV{QOOCb=s1*pdc5LI}1$3+b(il7OJ3Yeg-2%pX<p0XjgAYLh~'
    'E(R<jY}FYWgzImAK%B<wXsI%ViKI+J0wKg-!dk+>(FwN4C7{%hj_s}n0%kMbx#ThK7SQjN9pAsBvN(@P%9?yOcf>EL5>&!8%Kl)t'
    '4f(`ebwMulCY)=kU<BdrN`USPMRUp1a#no%16bv=LLC20%QKnmy<|W?D*_H1SYA0_SKWinauJ7dxVut59|gqu4$GqOaXgvzG|CyK'
    '8WIqw-~NEZkyxk=>8+)j(B;EKMX*b888u2>2wiZ7I)8taK<r(@_CA+6N37uUd9q0wVS`7i#yGzBT;5<yD??a<3NVSSMxE1r`?0Do'
    ';LAt8W2zVRCSE;IbpXd>f#WEP67kKfQXE{Fd80AU;c1d?6R=%Xf=ZYkPs5m}sZ)e;k~P{95c%oR@zI-)P|N3KFcxu1oD+&1M+h-m'
    'Pg6NdH&y!%#|B6dfi%qa(^Sqj7%h%vCTmR|-l44Dl6Qh1ofh+g8PzJm+@kAA2@`mpjd>U0rg2(?nDW<85YtX(km?ALNnAS3GRmA_'
    'cTL`TXd(cwqgvCYP|!FH>nSSZ7_N*m*1hC(Q}ECAG|HK(7kt<W5d#B`oU==rh>^}Br!nKhormHsg)({x8_dOUI3RVQT+d)KWXvdz'
    '=BhCgIcP13Ql6>$0wcb#__=_Dze@1=UxsQ0vG+m(QAoe51eG8fPxaMcK_9j7C8(!F_pZw5oO1;YeLY2Ge1zuUGH^XCzCZ)4E~aOj'
    '2z<`aW7i^3R0-3A%0<B|VxF#w8RE~DSIUQeR`N|&pkXUe7vw_C!MQAQ%whC95B8EK-1<Gt@#KirlI0oE#}Pux&hxjP*dAh6m{N(4'
    'LV=_(tHO>P+){B}_kAhO2Q&wVZ+!g(l?+`~0`v`oxcDyET~R=I4=TW3ut^qHZSLK;2rkZ4`;-w1;t9vW?n*!oOCQN6;JitQEZPtW'
    'yxdPyIS$3o<q*O6IfW;`x==3Gl;nb$&cy<^yi&deI||Ncwt4d+*1x+Hm2o^~cc(n%*AEXw61EGBO7QBIN+TM#l!i+}@>I`0xJBeE'
    'n^}>m0tg&nw37J2RT7cuo$@OfsS!7$4pgkC4HuIN;JfBAE1`s&6C?OH9wDZ$!{U}}83WN$?FzhlV6+?r*OMA%Es9*tgZQmyRFC#1'
    'Q|h^O_pM!ukhd+n^fk}eG{}_O<t_!sE1W#eWh_3JE{qji)zb#zTD$69h6Lo0kNFs|HssX<gw(MZny!TwE<c)Bso){XgH8Q={&cRP'
    '<3IsG!lxtlzJdovxC*xMUeb5q(eJBb)XQ)GS(G;XJA1}Cw(VC>xE4z%P|Mua%GTfh*L3;qe@l1OvUNa9B}l7k7?C?hqn+@1^Dlq<'
    'GfUto8T>4=Ge?B^cSlfZ-w|;Gqud%Ic;k^S!N9nZ!{J;O(RLHnO1$w1m6+1MJ7Pb$6)bLdSDI#>sr@@)&w|bKUYoBT04^Nqxy7Qh'
    '8Sw?PV6j){^)r@j%Ai<`1cH3?$A46bNaedSXpnu<r)LH1L3Xcr>zNK+t_%rFY{L8e+uyT}9LYJSsElRE2yiTbV7;2JB4*3#X%u62'
    '`HuArLt^eXh!$KWAbe%A?~X;+gD{QOwXPiAQ*lRi4LXOxzx-{y{+GW^MO@E@p|L6?!_VQA1L{rO7!z+9AKsxTOP=po9PxoD;sp<('
    'q+|?Bzyq!I$NzmB{nPJ}alVZ*RlxV8H4r1G#Y?dVE3Y2lT;Z0Q6$}1$vov^yrR6S#B9?q62#*U|s~ZW=QA?tbEn^F$+0Jsdi!HD4'
    '_q1e&V0GGG5v_p{uM%89fR5StKmL9m%>McBAYpDVS6|Rbv>PX)090Ehm*wzN?ImA0SH7s^Zh7{r1hMj#D!^gS)l@YmP;W$UJm3nR'
    'EHI~BSjq})?}iJ?N5E)ribL+|u>9%)Di~_L6Tp3<mjC(hSgejD;hku&6NbPhtVns_9z%|Wwo7s$nSK~w+(Csm+g)vs_Gy*f!sDNb'
    'UfKkEIO)|Rs^qi;=3pLj8$ND=ue&R<ZM8mO@&3o(gL1xH;+OJVHS0Kw<eDQF%P+E2SJ-$rc`RP)BXw|3#XU#99<<y){ZB;ZeHH9N'
    '2|iHAZkf^zi)TH+u`TMtnX0yq+W-7_+cktOl#fISSSV-9{245JLtL|{K4EV>qDn$m+_4_z1A*$^_`Q07bBs*^CyV#pY!4<5?@?T>'
    '3<&u?u)nhWB1<*Rj(o}UGTD?Lvwz24TmtkkSojot`}-|U5B?O)`AXDFt0hAO-EJQqs9!|ySEf+Jl2?E<{t&!i{?!GU3cG{r>Jf1n'
    '&ywfbcf9ck@pE*Aw|%_otNNh~!&jKqhO~MMRJ4b<-g-vWOtqZAH1@vzpU<>cKq{Mr&vPU|q<PY!E?_cC1v#h$6>tr~E#SqDgMa!x'
    'Ey;{lC2q3SnkB;3pgOKAgQknJFIewwrLUhLQn%VObkWQxz04wzOk3s?)O?45x1&JVZF$m^sQ>@z_r&f(xH!usK_v`JVMX{KEVH84'
    '?!he;Hr2`m?Z+tepMEbmG?Q#sIs(487ZCag_9pYy69*?esOD{cBcXmcU{K4FfZ)(qAcEKtG^X=^{yV%Y{!(I4E+cCLs+=MG(dXeK'
    'EjY=4^?)nL>R@lg;2!8JuBWJosfa3Q1U@9QLe!hP6c<qlLM#x9uhoS!WvuutV&Iet`|r|ROkp%=LZat?{<{~3n@L1#qyic)C-{_o'
    '-iz(e1ju<k#YJQ+VPW;@kN@}rT=yw@iBzUq^j?XFRUh_lxS$$u6E<G+KmOy-qNJyEq>?Cw&9u{Iz&Z^VP^Uym44;wCe>{8hk!jGN'
    'W7ts(1C~ByFtRAGumgcX6!JSbPP~);@xLG@dMBN)IXa_n;b`u-)8S<xdd}%8*#_C+ooONzhc0DX`+DNTJ1HygZTWku;e#6~X-UaS'
    'B|VJhD?V=Z;8sezQrfMZQS-c?=5i2@qnxwT`)1+8>hMm=dQ#S|>xlQ$QqGrhJM}UGBOKgtNw*~>4^+yBcT(1nvPPNPju&b8ba=;Q'
    'J@sC=4Xj`w(CDs;biR6Zi_!>J8F!A4;6ODFz7U190-k<kN$8u8bgG6hl3WXVJ6c&mE&uSI%Y(l{c@`l>c^)j;V7Z<~IfEgQ${8S*'
    'icMU9(W?hsLsvD}#DhMMn9^N|*H5^Pp?ZUPf8MOZyjI}V16XIU`2}jYY@E7$DAK(_I(*_fuHLd_WD(Z<c}q+>A;eX!%$pBslO<jh'
    'BBjm=t;cJu!y?PVO;)npZ#}``!Z^<gl|HryVoEKch<7Oy)9p#28=Mt$3U)a}+@xJf3Zdi5W+f@+o3ODc8pEVmB}M$^BgaRqcwK6-'
    'SSOnYi!f`9!zF*#s|QlUlp2s5h7f-5u99y_zEwVNp1>Zao|ba9l(Vb6Q3CFN??y^GQqrk1FN?7DPIV_`T`B8UxszhCpO$iJwAlDD'
    'S3i>DOAd5EL6K)ooZ}b8*{fSF&44VHRMO*GzjYZ~AmFP_kcUCh<bGiCUp<f-hSXq$u@Xed7s-{82X{{&Qhs(VDWx#}J>F->!3)fM'
    'YYEFXUB>l2CgWif%sSyJ!39h%07mkLHYVsz$}7=s(v2Q7R5wA&;!wG`hNx)q@|FZ%h=8%G1QlTZ4c%iKj(d^Z@x?Vbq#|dU9I7iU'
    'e<=%5fH{i?GkILV)2>RmhQ}gB6oB>OCVb>b3F_)1n7w2}L~|9Utl=%Mlx>=--w2pO)I_>?S#gnC8pT}cJx4W39z%Rod3D9xgR_|&'
    '$ku!mVU@tSbBrT;%xLguH!Ey#a0{V~BYgtt4gqSA?XIqAFlCHvgudGlIu0LYj`wa{`Z8Ze6~tMO$Z+mVm4H;$Rt4B#5ueM^!fHt_'
    'B-7641U?g8M+`Bf7xgq3Q`2BE?=C(P>dM)+WMe}nngXK9dWwt47_lf|6Y&I=SI%}N8)U*Z*|1q)mEZ!N6aak!=}6;_#)F&LyW^rV'
    'o#5D}LAp!`p|7B9-n&6THL>iT6>g$+(x4(S58&ZF7ni94ad{Ih_<%dPaHfnlqzt!E9&dJ6&c-;Ou_$O*tb&ve;@+i*Z$nsmF5-xX'
    '`8L>HT^z~7b8sdcSQ(|EM_@`lq;(v=_mt~0&2lCNxJo)+Pe~cP|D4}HB(h;U3u+0NcX9{Mg=s6&0`iseYEdSn@{|o8a#*Cn_7NwN'
    '>{6CtBj^&p0mm;yc?d7^@@g55!LWbMtnj#aj+W8xO4$yR&gYDIyFt7zUXohEf<8lD&s-oB<1axiVZp;reIoY7XcpxOjt<_XETX>+'
    ')kTcdG6CzLE|h6I@`;$me()^str8aET+0_gia0Fb1{>58mWfF5Qo!L;bc=YA)Do6ySiF?Znb#W^g1yTt^w6q4<d~h}OR=5N_%?<?'
    'l){$a^%EB!3#N=4WCFVq<AOJ+R}Z*`C4&H&#<<ufe2iz6&~YdTywu~)1%K%s{FnI0Fn!vpe93{6R`Kn>ZNL3DB*HBRmGTXoNXYp%'
    'Z%|43i##~la2`O6NN&8dyi&g9Gt#@@8E)qrXtMbjjC$IDQlIyQ3lXa3!J1J+mEaPFDgob$O*CT@pDJP4v|<<<F9h5Y_)v?&zf4IP'
    '=??&^pA`4^$?huorsSLA78q0)$(24pgghYPJ4q$dY?+cWYP8&nx~L_j1VBOztUd<mQ#4=K5@1(k^^2_*<A`AUz$SuwH;6`ngW*t;'
    'xxj6dum11<D^scOvbrg)$&$g2G7p0>YPP#_J}>oQjqej4N?urdaQI$ZzGlY<zQc*3tRvqAV)H88($<GXyi0KzxT<u-D(os)hIw^C'
    'E}Oh}#0Ksx*hU*3iCv1zly5M1IgL5X3Jz|iv?ry(jfIa%3|sDSKaFw*V~P>?Yg**Yb(L2f!Pa6Pcf_quL#$9KvP+^AJAj~+!K_Fe'
    'M$I9D?AC>8Z$CzDPgiZQ+0llNIxerA&;0YHvS&-9FZ6=&AxQHryOqE3$iz0Lt6E;&EM%|PJCE7Hfk}O_wz^94B>VP<y)yhPI;`dj'
    'qb){QR{<kab)j4cX(g9ky4agiT`1R=eeJSz=py29@AYpyGJRe58G(p7S2vljf|+cT^)!|9eP+)ul?b5txgaKZzCUX3JSKeD(p@zi'
    'CfkGUfB35hz^*zk_76v$OQ6nJEdHtl!i0H@WIr59bo5zJ{z5HhGMPnrCn`SK31oe82G-%dl*eR?wGqs2dMUWq#v&;V{N8+M(y+6n'
    'x+9iES5Z)W`-5B~&Nd9@N5-sc0!2>)TEL8@p5}7APQ*Y6aqPbRVHQX#;u)abujQ*E3>)dU|0?;CsT=YEZ2ANJ)#}^-l9Wj~4bK<j'
    '>yEPi3gs2JvgujN5Q&5s-L$vC1F~_IY}YNb4OWXU6Oj5<!o+DOuwBDgc<kG`lsI^0!n7>c_0>27ol+0k10#`Oc`8Z8Jhs(GF{fH&'
    '2$0Q3C>-7+JebHJ#K3HSrr2!pjYo(HqnEAdQiQTE0zxvS?N$Ar%X?~!JsJ79oC4JiyX8tZm?WUiWrXHajxx4?hXXWpTN)Ruh8!JC'
    'vMi}O_|`MjvshfKtPFQ$4sN8R8f(b#ljz%j&G;&l<rt=`rqeBjyqmhJ_|+4tV+uW@%nY-KZ-0QHMgudF@Pnv+j|zxQ&lOmd#+Eqh'
    'Vp=YYHe_+=(D}_l`apD1OTw$(cIAsf_l=37;KN9&gy}ejFhF8WMgaRlSR$*ZsElng*CQ5<?KyCW{36eC<+DJIj+1!t?f+ou7LrQN'
    'MOe~fdT+uu2Kylw_wQ&|)Gc_iP+36AI9M*j#m<6j{}!bkUb_=EOX!4Y`n(Gsad3;$UQ0@IP{r^`tWXyr+o2xbb9r6*E&SLsg566P'
    'geu9USU@ph&_$%#s)Ktspu$=$^*#hkRHsmtSLExqyvbl%ggs2E`iJ)@Z$KN0^0vfweIVRgPoa$Is@}oM?rVX0R~O`3%&|=btp$1Y'
    '_IeuS5JZB@0T`n#2XHK}$oE?E9)Ll6zTPkdRtcs+O(_9el+GrYuXoN;wHvQR<R9$vP_h*D(OPQH#E^0SR!SRE+N)*9ixg(Nhxbxm'
    ';0wZ+GXG=~GTR)y`ABNXC_?<zO%tLmOE_c~e4gnp^rU|>Q{E&nz$Z_`&5E&WgO)b4`ENXuT8`9$b~cr;mCt)gDJ5gfVyfgJRAF3d'
    'Nhu|BX)zj%mjv{oykq}P%F2qdm{UvA@c;QA|8{4_$xpu9-E$45`X?+&6aOkTS$j89Qsx=*N|mYRY5z{j$}Dp%6wa+p(5nYhL*^NB'
    'LE>BGld6Q2kU6zmm64%zZtq4)%A7$)sWMgH_V1*u%oM9bIk(oaR}Z9y%o-~{AA%S`d2n7=_Ucwj%j`i8$If*7!1Bf;sfBqIE7MM~'
    'C6<q1vc@62e#Dv?UiD(TN)+mP73{8(uiolG$G>EZSYA1wNpfWwo54$|-oooAQb(6Mtc6S;_Dj5eB6W=am$J9(ja%8y2LFog_LYq0'
    'S2z1omSjoRhqW!)j*Z-u)O0u1Y*J=7<=wi<K`v$nn0W_5E`rR(<lRYtc{dJD@&-u;gCLU|*+BlryuW1D^Q<CSWViM?$B?^L)p{0L'
    'tST1kW7S%e;jw2}ZQ+k{0_8v}ZC1gZtwSgxRD`c?n4z#yhsuwXA8^1@)W6CbDlg=mlZTbKs^5tya->MiQ>)yt2pd8XTGk%NZ41d?'
    '=dpVUDxsyXit&p{S>5lvmYl0mfz1@kjI~C%W;06`({5pINm41T6Re0`m$10j18q%INv#<S@vmp;;(q2TQ*5TFjMka&sa;BJPt>9E'
    'wZ`z3{2;fSq&t_hVuH4`B|#;$4)NVTGPsWZVhv*$>9g?&1|MVRqk(a-WHYXK<nDuR3{Ah9d9qrj9dZm8t_or!#yh`@e!WW*7Aman'
    ')hx@U1*V&-AJ~YM^&x3tN&^-sOiv*td4k7p2m$B<^#?umCe1TbL_-N=7}*?!WXKG~K&j3l2^uLVpml)!F>OO(kJv+f&?VMcfiqY('
    '7{mCT&7{|SYaIdr*2f3FZ&1g8>I7{{rPf~C)<n;P)wQ9$ama0uLXG*ilm(3y1dYtEMhmAQ6f&~q&CQ@2qn$=gScuIf-n}GCZxX0d'
    '%)cfZQ480S=Q)?+tFd2WhqN#>n~zpIeU;q6ML<Ig{ecJ7bO44lD4%A@gG0z@eo$XQr%@2IfiOJ|l|Hg^ncC_GH8f%N8mQi~m`KSi'
    '=LYNd-PlmNcPK6aiUDh}SSOi`4|d)cH<?-93R$QAP^bMsG410&>Z+5vGO~e;=Z9QYR9&p=0#1B8>W#ew=vR!nP@w8lS1Xg}JNq&O'
    'p7$a|az3Q0TW`=mBv8F~Rg<@;imVrTHeUe`<P?vcDc)v^$oN!$dilxj!mr(o_o6_DoXmWx7vs`Lx5wW|fCLQ@?W+RP9*(5oSX4tq'
    'F-|V}itt;DfBQvNse!G{lxRE{bKw>;f%->W6}k^pQ^SFDns@<#33cj(HO8f`H}|4YZ-lQ*puPII##aneI`+k%Nghh=4)Dt2UK}Vs'
    'n4PQJVx^9qod}RoeIMjXzOD~A6x9$w@Ekg>1(!BC7D5V#5JWIW^9KSO%5X`L>>N(M!mCI<%-x<k#G(kgKHPu6qaZiQZ5s+dq8cdp'
    'RNa#IXmvYFzUrAbH#UT=l~8kvZuDa{$6B-vhF&b~(Uw0?w0->yI|1#C13H<UQU3~S7(}p%D_1$tRfOfN;(}E}_=9i=y+Z&7OfT+>'
    'HWW5>LWJ#ec^DRl*0dSq(*7Xw@y!&N*NllzQ&=f<X;>=o6vh=UZ0f;ic|+i!kRR)H>JOonb!lH(OQ0}6vO~GdIE0V(=;?Lz5Lueo'
    'jaDW6!I-BLa0OcFS(>y}=jcU!dLSYguL7rUgmh`&gX<T)X>2dj1Ym}GLwrw8R@_guf$v4sTmf^asw%thk}T<vzBg>H5LwPyu`uw{'
    '+ldgU504(<>3{iBnN<Qq7KaT5uf#)JK(w{9w0CJK-y4VQSPnP}JF85__2Y&Z`~Jw+rsH#(neJXpip5RRrTxGQys_R3L&VdsDa>8l'
    '0Ngm#t6=Df<J36gT8HEh^|3kVk?+`y1G|<IOh_fxeKm-NXV@?F{CG=p&3t6<6xuR7H7m7p-i<*gEcWZB>d{jH%eD?Jz`hwe4W8`2'
    '!zt~w7qQStp|R@x)J&JQKr}S9KlR?s&D6A^4<F>QvOR3J(r}^;gvoQC`>Gdpep4*4omz)*BN*wW2X*VId7X$a#f_ch{a1D?tXd_z'
    'r^RYj^dbPVJ=VsUmdl3MiNIjx*xs62-HSAzR_QMMFBGLU5Y<l-p@@y<m7Oi+)0vS>nx|h%>@>Ft32hw&aX>AheO0k~Q^~w|_cF;R'
    'x-DJDER=^b_ElGl%qCE7pj;f;kT#rUa-$zE3n=II<G_!g)Vi-)XBRRt-aR*q8=KE2US~7(2Npfj0p~htLmxxqnvd50^veP-L$c6Y'
    'MR8yYk}sUSi?myL%%^|UB)Jh1VBsBA<PB{pMm94?B5^}yX&X&62CyI6Cy&)VMwPaq4=-%7ZJlH1_RVc!W^_F8X;@1@c-gh&Us1)~'
    'r7cje#uqGYtE;Bl3!+^gSp{d*dmH+G6u~(i`A{z_po*iv;PI^WzFO9@`{_Tq6frm+x34y|E>a#SvVl*3HIZ^LQ%L7U#V<@t2?l4&'
    '6@%sBr(cA{cj+vtDS+S+h@g<#18D|ELjb{(FL)3PKdXmirIs`-0fX&ftVLlJMHAJ1sR<y4LwgMl2F>H6d4NIAUc|>rG}cXk44a!Y'
    'x|!XmRDIxi_PSWzz(OvxJh|D}jbTBEbMgJ-7oU#*boHrH^}#yyWo8-Id{|9|348v4!+l}lygxv<2Zc}l6<+LN1qi$=q-NYIszdPg'
    '#X5cgTe|O1d;B2>`VPXO`<3*THa_bRe7Nf*AAV|P(9)|MLJ@jzb@!DOD`Dmx5-6&F0R@*xx3jP7$2J6i2+J|xA2Z#2{ya0)k~(so'
    '7_g(E=85jkR3`$Kz4CqxSQ=Io?3)krmfd`X<<H!u1fvFe1at8Lt$R|l91^H-q*uB)r0s;;+0);yu)amwkR;4j;MqHj2X2!xPaFb>'
    '*wgI4eh1SBSO(Q!e>fcYwvvzDV!D|w3+x{>1Q3z0#eH-pjLekShpt2N$6C-whp_vTConHxhv4(Dx$s}T#a2m*O_ixj0W<P67cURF'
    'kCfNH@CwOgYw)i4ElaXpojJQSaKnM-^W|C1JHt*CDs#0hMP)Sau)4f=e=l#Yd{A)qeJOLIS;4A!E*<hCew{`B#KoQD`8M%RGNnU('
    'vOQ^5dqx|09nv2rXPYN4;3nWB%vLX#MK#A_Xg4MkHf;Bd2!=UvjI^$37<bZDOnD~V^DvXcl0WW-E=a~7Prr1g+lwOElnC^eBPiR*'
    'm+9%3tRr=x=5)3QhI%U)Co5*V2X|-;rWdi$h|ri8K5m!pDd%p~!nMd^8V#9NdD4~Wr&u9dbg|Xno~k*Vmb9=~bImc3EyZ1^EzF84'
    '*`8(v$C@e5vmQ)03!5n_#6CyvMr&W06f6%NyoAB0g<E+vGWZP7Udhud!7yM^a!H{MEx^{i&$IrI{lov=1S_Id4<m_tH|gZgz{td^'
    '$T4trpXFDXyp+fH`}74&6~Nnt$fT=k#lwUx)o>js4iB!<s{U<K9mq&G*-UC2qTw~bAlALPbe7^~E!A)xC}z3lhiaa*VZ(7?STamk'
    'DK{?~qTx9}s?lVNq+C(~&ZQfK1IOSg$;;U~cZi1P0I{A@&CPv9^TG|)a9b$a*jt&o%yh=(kPW{9htzG5hglUC+>i}F-#_E1NSfw7'
    ')PkVq;nGq7GQRbQ!x-jT829EDIx3c=U7XRt;|%P~p5w4al+Ke?S=<*{y0XTLwk3;nz)fUGQ*Wh`eyBcw(~U{F4R}%!SZJgb%N^+|'
    'iuSzDW=cR;u6lj0ZT)bZPN%TBQzJH0U>Au?v5>)Ld-0`87dJ(FPN<(C)f5bIP975I*wf+$>t=Nb&q#27M1Dkl+gt8IHiRI?I^#c6'
    'os-g3w`y0#A%O~q_C9!}^HuR#=DAC*Z@Lj6Y4;aMXjiS5Pru|0Y1(N#P_23tC0Z391ltGaas`>Ju{+(KDpS*;P6p37&)kFKgdH_s'
    'o15EWWtwvN71nS#){PfjWu#U2_UU)M%7mG*o`}t~)aBD(sH^%54LtblrE#MDb7zN1_kmp6_kC}~ckrC;h`c6H?pUv4&Gpp3!jms}'
    'sJzkhyG}R}pyQnLc5Sx_lpE+(qGuGGaU)J#&-qrpGUbjHcSs)#H2m_OH_L4GFL-gFJkQ%ayM{vxJd?ez>d$-lCh>#bQp_j^!51v4'
    '>+}Zt!8VYtc|44ji&p<5P6=Y+t|2^3Y&iD1U^)Crn%|||erzc(lKCoUtE#N~X_i<{OTlf`h!cSeuBm>k@|?ypZ7BSRc1*yB^#>8V'
    '!|{`b@J3@_SFkVCCcI3n)Tmlb2qNUkZ(M_ic})IO+J?f9;0}cRK-2XpTS_oPT3!PtQqF`b$t?v;zy;e2RYshd=0?q(h9P^43(oT|'
    'q&R=#x_(UvVoWoY`>F>08pQ<BhVWt;E%=&Sv<xzql|v9Q)Vt7Xdc~r&0l34lJ_*|2adm^$5gUL@n{K!|&J89io7A##<l8IL;=0Nv'
    'wQM{Z*_yz8WokxY8$ugR2c8#v%a5w`afaD`LjVzmwp9+nun*l3K=7m~?lG_oEq;dtY8=?>M6?@#g0X=o(=pvgx=@A23XQQ1h40a}'
    'H|{~3a&plxsh$^ZNI`|;fvqX*M&&as4B0@qu?|-+xb(xR2OO773!3!m$NhnHfCIfJ)|1XsQ{=o)O9=*BDtbq3=B62502_cC4YY1('
    ')-y>nxx9VPx-nqKL%otuMZ)xsw`d4K!~xsE8`kA}oNu3Wb+xyp$p>UO;L^k!*3WxW-9P=ZR3cIJN_guc053cT&os-pkB?#Z2EW3?'
    'b!e^^*P&UMEM4?;^*56s#q&y#!epSjEt9UA{zi((jA-ZsGPRB|jw^4f_iv<%Y)pfekhQv?JS)G%x3gBhw60m6;mC(?psP7=ROvKb'
    '$`CE<75w&8$PUN${xlSo<`elAcR)-`i@u;oD=iR&t^R6NEx3W}o=e!42uZJgWV>yJO5E9ALcfPCR|`h<13&>q#v4!nR4763G{aFi'
    '@U=#{5Sy&JMX-?o30;tRLmf&P0ZmMn<UO&isUoW;eD<xiVzVRN&RtrX{_%-z$s!%=_KsR8ra|5gVlyQeqDR&jifSH}d61b*w~1~|'
    '6iN6yQ^|;+G=KV?=}V?E0NoHAM)n=%;;S@|yfK{Fi3!&3Vyflj{ilE4FySeXIM%L&!<AWa`}EHmvI66wt{A`JH)TJeQ6u-L$VLie'
    ';#jMY?wvQfhix53tkzfYRB9u@<oz<+ng~fMs_g3lpMCSCN>)4%K}w%-6prl0F|oj#xa?heBMDM<Z$vHOVy$y95_;J<3beUFmHcIq'
    'J^k(hs%_RoqC#}c{)T34UKUdf#t&ZXzvxAXjI|%(L}Zmc{VY>ARDwNAXzODf+Iy<q@r|O~k_0JTL)6nj@PLK6l<AN_QN?^;&j!_6'
    '_uZ>+ON8W@-<7xZAuE_iv72ACltMp{^xaF)i0Xzb10R@6$Nciv!~jDoE?m5|TN{g~f6g6%Bouj9KqjoA3WRh?lT742Y7v_$kO^Ze'
    '6X<{i{xCZhrMD(RGOC|m&6dJyiECwgBPGE86}La^Ifl&K!Lqgk*^&gQF;^Aev5R`2%H(ioKf^(~7PUP!h=PzBX^@RNMwfSBv%BNm'
    '=~<RsMeS<gDl}q~->%Y~D?LC`ExT7yR@&zTQ7EHay$Bxu629L!lE6%~6Xz@*elTLqx#|F|u;{kzxVqX%5~)$Zxyd`ufzE_`U3DAQ'
    'wlo>vt2eQIHKz)F8We>5zOEjmxnqxKYobVEc%^rw23j_)o_^;xOeUpy_jY!$_l_MbTA1`+(uEhjc83$!okUnN(k|nj`cEoNzHlpR'
    'BS9o$UB`ZB512ksIl2yIlp9iIZ(mL3?x#uq8HT*w0@|7gNsn_6HD)UyZ9h-Hc}P2LxZ&*e7`(*DJ`Rkv$X9Io^zU#GL$XSEpcPvt'
    '`UKpSknzca9<N#o7K&qEYyNys&&S*(Jc;d)ib8kvUe$qN_uw<u09r~W>Y;8*zgHb8oO6?bHO#B)Nw+3KD2GDto7d}C&$_{pJ^Qrx'
    'w#&@y4>=s%zh_atm03T=Dthc~Gfq60+TN??cga;;8-N>7$?UzJN;WutroZHk_3?C<J}v5B@N@_Fy;asT52gvgjq9s&f7eJ+a0SdE'
    'iQ;tmy`E+)q~lC^G{GUIThgPeKn;Jzh&yriYW1PRg97RpJo;eVn1Z!<spSgrD;O8E6<5;=)aRsWcmU5+?8_*yrWL3a?0f3<7RN_n'
    'io>Ph(}{NLf%DtyvL)AxDq1Vs5Btpo#|2*%)8hGb%5zKjy-t6S{rUtOVCQPb0Z+0eS;e&l_@lPzbI6ZNUC5{-;})~aF%Cm7p-q94'
    'D2SaEm3+jX{x2MOT<$#mWjU2pTS>~hRo0twYKmojl|Zi&^c#6S1Hnh>*Lm=lrEAC^?aAxUxV#O#aHyJ6s&tHJSn2|gB>>?1#YekB'
    'xG>9Qk-3yWg4kYzpOrGFQd2_!z>YxmkWZ6xohP_>O9>?OY$iF-S`@c4c_WHtFCsu%$lX_ahVo8N(RbBhfR&Q5@<)xcs`H}6gd^XK'
    '2RJ&+(WBt&mD-(`#Y}om7&f#EzRx79^oY`MF8hAHEN<DEwUlCF#n38BnJr;oy0!JyOHhfiO5mFWf3dear{&YnS@H1nO9N~eCc~Mq'
    'jy#pSKG96w89YM?u366R#TD-<9(vaqw%uBOKdyLR@zmhd(%ijDvt;R(&+{B!gRT1$&B|Sxa#G#Mr=vk^rl?G)GBmaEn0)`ATLFpo'
    'Z=ek!c1|AJI^2?=65157754OhELTsz+sO@ea+5`K>32&R#BC<4yfy~xkA0H4PmUmMn9>Rk4s`=-R>27v?bf#>oQ$(%ff`V;M9S@J'
    'I^C6F5<U<4_B20+-k+6YpZQafuXp$InaNfgQ9llSnsNj>sM&3({2}>z$jg-0Nkl^dGYs?^_*lQ4Nk+ihy_7ETaZ7@ag>z3!pxLq5'
    'c{@w<gnJeDGj$&DT)H1y{f2`>>-Gtr66!p6V?K=R`ikYTvE+81B{}>x?7lC``(m-6w#ako=)P%3=s^AF9w*CX(gbj>8$gf!Kpoy5'
    '!`1;5QyRh_dmatK9;idzm!-NauS0lA=O!)k$0HW#w{sQlL<AWHk$n<6s4z0qg0a%1WW(A>@W;`>i|oCr+9~sHJ)3R`LCCaotO)h9'
    '3CHVIxsvgsdd=99BvLXPlwRWCHOu7MOzz~nWo8}H_XndIgs$YKzzG8z_;9!oDH9qX)Z194E`<}*Y$UH)$p`6t2J>ch2sV~xz~&qg'
    'R>W`8WY(qSE#is818ZGKPhIdg49E2Gb#TfdQ|*_b?Tou|`6|Wiy@7YSk=NDAp2O}ZsKi($YExc22Z_u(%K1i=X!O;B#+dt4V)QZ%'
    'p$JbA&GFXe0==lB@#yD{`Po0nt7xQe=ecW&_V;@g6{#_$9HX=b+8Xl>!EP#LF+Vyucg@twQ*3%9?Mrzo<(R9T_dSbtl2l4drEk1;'
    '!;@(zQ6(dljQ$7@s1f}g9Gp9bZT~<Is3NKL&>Ffukgw>ZC)iD+TwqJHXY{rw*h^GNl#OmNyq7U?Qcm3EoGnT4l|}>S2kj;U7f9X~'
    'lk(|zG8TL6C8nAN!Er6<F1l=4Z0X)^%;x!~o)ky}o|K$6pPSo4?z!BStQJYeY6|N>Hx+8{Roz?mlPEP-slZC@!yNF_Ki}xg)W!=&'
    '0r#-dexTb3S5H6Zx3lDN=dD>h{jRjdQKzJ(EekafdGN+M>sqMY6%s}PzO5UNyPG8#OPPYfM@hCVg)*^~f$C3{U@8WsY15AhHst93'
    'K-X(86OPv$A_)08(W_yc2Gc1yoZ+}jl-m*^=>=LKYQOwedQ{}Fr39n?eh+kw8wzxZX0GGQZd)p3y}E3o8pRq(H-tBmAx-1S2fAM<'
    'ux0Y}PX!bjIJsp)-o_~~(yXd^ni6{x*D`cVCo&eS>sx*IxC~>{afQ)HGpyb@cHYyfVnYaGJRWIv)K1I_Z3zw;M1uic;vMJ)gs}Fq'
    'm6?`OtfsS+w>@3t0~+={(9MVw8ExD{VPCiJdQq6g34GhGX_!}<&$(Gk$vBI6+Y%v3$My$rYMVL+>#!>avn@^JqS!V{?35m6J6Flm'
    '@8If@WJ;%x(O^iEMF+Y`b0~vtELx^d{{$NyGGau;7MD8xIZ(@E2XsH|+;1a6B;t|nY|wijm^*Xx^v}7a)aKkE=1$0gHTy;V&D<^K'
    'ElEM-`GZhffDX-yvbrrgLj4rVMA}d}<aw+*OXA%q(EdOlHW)hF4(Jfy+!m(YerQv8Y`Jcjda`fTtQ__F<!$LIFLSvAb)$2gC5u}O'
    'a~r}Bu?=Yv)ZTeacivQw(4lZ?;Hcw#p#EsCQyFkCmT9)?(!kNX>47?ix=!!SqiI9oOTRKwKJS-Lit4jN0Kv1r2kNuw8rzYpHUvK&'
    'YmU+TUqAhFBcp%ZBe8@}FZA{%fS}VZadv9eiwH9IJ&V*6mh+vxS!tGCT5w~o#vG`ZrmJ~6hx3d&1V0Ki)9692(n%`gepuVNdHQe5'
    'ZUW6;V&izA<w=dmr(ag-XPkg%0QL}vyAD3pgFfC)16qZupAS~VaK72#h(JpT1}X}~pm%svEp`&jsVg&`rJHfVhdRtuZ#Qq`-J52{'
    'Ap{YPut{;Co<iR6K-n96tSpYk95SlIuM0zsMH>ir7<pPcRO9{OivDBk5d2}R{J}^UTww|&S#)W^jl96#1^exKmHHYZI&(VE<L~G4'
    '<ugqnTpZ}u9MB@w@|FhZ8p03916sR0Q1>rqQY=z7E0+?C=fzq^^pibH@CCu`9TF%W89Y#jS+CPOe5P#RbG&4qL2`1EWjrQUhr$nN'
    '#r8lwXdKBm4rN$}*i;)v`kZtKK7$(<d=Fa6$HzO=Yrs;Gbk5hN{Ok~d7zMtTxOyR%7d@Fc1Q6js+Yc-!3FD<%o5`$03d&A_)cehW'
    'JR{Db)uAt6#DRTpX#8Hj-78vIOL`GOdNj{_pdM59XIb*O3BdL3`#@*xMYX`VciABY<qrd`A74*$rKM>@@b%lEzJFd8<>U^pz|LM-'
    'KK)Xrle=DGqG=)+(0=lPx{-OA@jbKwxIC+Ppq^`9rpq~RYeVp3Ti84S`1H%2dHP5CD8ADQlMgEm`yQx2CqdlO?##<XLjWQR(68Dm'
    'H%&n9P_u{6#9p5BByk-IUvh8XTu#oXDSad~1gu|#Bbx!}>puNszH^OJl9jY-?xm-22-(IV5!)ic0F@F4$!EL)z*<sZdQ9v<edX*;'
    'N<5DZz@_;!;l6y?l)ahUr90=ve6~^rg)NC5HrWIF;krJ@=V6g9=)$3;EJz>x<(@V9X?tLowm^OUlOqhZcI1V7e8kaJm$pECo|7vw'
    'uS|yZm6oy~eXN7mcpIeuTD74CXhS_b=NomNP<y+jEJ#b3C+Lc5IxVVl)gcu&)(++TNUs1*)3QTan6~{l2k6$bWU_<zG{bnm7qxI{'
    'vxob-`e7DDX?FH!GO(C&Gioy>7=~l+_=^n99aZ@hYfqhV(AGrg8&X>nl9(B#x4f+BkT^i>V@?7TPg+R#@#tP>GX*lubI`;2eNq2{'
    '7o+5GJzXuAQQ_{EN$&F;SpA`CLR>=+p2&#wca}&MK)2oi1da}StGuqD$mWvM3-ynzzLAAT1qARscwM|PH$3y#Qi6%N<_nB&%&#$Q'
    'sY93@ifk?i^mvdx{d{k@`zW-rBw+L(3fLHPfJH)0z-5;PZj6@zIGqQ)DT_7?aH@1{Z^y$CtKyy>^I9t4SxkEk+DOA`iPAiFbWye?'
    'isabG)(#}O_g>y&1XG9LbCLjlNE`R)F>C;C9NK3Lo>7Dv4mivJ#MhDhx(UFgmKj=<Pc_eKaicY=v{oq`bJ-&IX)*_|R%g<&B}t{U'
    'RO-c>c3=-B4rw#j%cq~^Ni%g@wH07$zDy^5&h>G@W~=`Y>WICFB2jFI{CK{9`q#2rz!=>7!V(dNSQas$?#><DMJmXR2r%M{b;yq3'
    'y~(CVQ4J-K7#|!!V)as4H36*e;0VQGy=h{~qzQznja2tY-kSSNFWFL2Jf?c{p>8r<KK*O<pq$I1rUb*O(V;H%Uq1bPnd@U-nxrNL'
    '#Eqvz-Ag%p`unH9&y(HvsV$K+lbFO!kjIWA%{dJbs6Yd>0DDDfUO)ZoG_g5)T{L7g_QseU9O^#CYsp*<lFT`vp#{Mz>cq79=tM9y'
    'w`EODnl#n)hKMk^(Xtp&-M+lDh=u|Ld-sP&y3AM1%(Mvtm{<;#*=!(P$s|ARMX;>J=Q>g)VzxZ}#o_`C7l1`axvR38wP6tXJP!l5'
    '2lFqVOPRmyUd@tpKHH23(xDD)c8B#^yv;->0yl4%dH@LjJZ6z5tCevnSicJO>Cl>?K(T|FScinOa!e!vitXs)s`{E>HrI&+Qf(tG'
    '0(`{wmTTBovVkzUNdqQ^VN04cvH_X)7I>9)C0EyOg*CP;J(p5`p)Pn$1n{(}rR!M>zSN0dcj*A85VVx>;{0f`bw%4&Efqkg$!3w8'
    '<}_4o126;29MC!%y_jeKCI&si#MkA#$SXQIY6t?x3c#t3^wHG6!W!EL#CrutoT(mvXsBT5@yPI@+LYMKlAmydmx`kfO_;rjoj={w'
    '(<l3Yo^Km7-n~~QT~~`X46wGTMWklsXNgWSY61ZJrr>RRE90sw%t0GM0O8P<1N<D|h$f$)r39iMsUvmZT>S*IQ#PR92p_@fW9G|5'
    'hx;1Bk~zytRXh)po9d<s$c&X4I8JYx+-;^%#NLkP0hhDgm!_PXE-f&9<<#!>xk=_+uC*cAp0bCIm-*&4n<*5*yLqK6!BxqH&pPxY'
    'FQCS_@b?d~;a9Cp69{)qO;_Qf$-FdKV#@T^v2wkU;z#%d>J=lF?8Ic%Qgx3Tl4d)wly|6xXF0NP%w_lEYUX30cn(OGE0_z}J%gti'
    '9oue8Q#nuNMzB4-DwBnoaLCt*C{mwwsE5q$B5_M8MxTu{u_cUT(PDW+1(<@{oMP4g0vpr#<~D>NqM?0upVn&Rt(vr90Aq}S=ET=y'
    '4Kl>NGcFYb)bZB4Q0HETAvb(E9a2%TKD|#>@u{8{)lm7i7NWKU)l^%;RpDM*Ek<|u5L3(D#<~@BNJZJAk2y$AS&9vz2z}6qesh;!'
    's$^$hCZ4Nuy%|@$7XSGf7N#;RuRFvr82a>Kd3eoLo4v^-UBZ+y-)%P%h9S?z04PuX?aw}QPR(EP#>zu4xR|L=bQ^+=;|^fsrTF$+'
    'So@MGStgU*1ymPbru`Jkcq#*H#VJlTn6IWo667n0-g{xt$v6Z70Ra(h4VN?pREK1T%7ziHQiinnXfy-?kpj3<yPy}gIwX6jY_1wl'
    'ON`d*kn9oJS0`MKg>{8SiL4uici&N+naDA0zM7@QeOd!0g*qO80KnQ?(t3%S0m-xY-^13+4fS!aKGb*`ux^Adlj1&0mOu1V<$e!H'
    'FO7$PrEa{=Fsi0W{+fU*V6@~{C)OZenpagDf<3hI&0z4&a#a>L#cGzfnnc|+ij7ok*cNFQv^^D~7~j59-(p?n7U)o+^|9{W)wZQU'
    '46XZ>dS9!v@k$k`wj@x%X31}?EXw@F(WGjk1lvqC<{7WdL(!!H!>sDnN$ZQsvRs-ly>)ZKy}eg2O7K|0s7rWq&5W7Dv_mHnTQ8>o'
    'Vz)V!Z+@=RrIw7Xt5bmJ<V||>-Q%afhx0NUG4x~>TVJOD)`l%<z_cmAElII;Q3@d`rg!o+=3N^iww_7>;QCN{XI65{MbeAFwri**'
    'sY)O#Gsj_`4oQ%7d#_Zh3hxb7&>8}k9D|WX1lwH$3T8~RU9Vn0W4GCdkx%UL0paV(e2O*%jVWMh{FSP1y)9OiIwR3=2)}pO5qqUN'
    'Eg#K&-BCCs99Hqj!YkE7xh!V+eUjGfUKD7$BY36GxK4{@X_7V+K92q>pC_BEYTg9kQq$qpn-}kou$J&Mjl#b-415`a(~Xj_uijw}'
    '^Yq`VvRKn@qY?s<q1Z?v*HES_ll6j-h62XNqBt;n>OhSM8wx-4p#vrSi#M#5r~h88kpozgRLX}Xzfdpo=1NL^jnNRqTgo3oyA7Fn'
    'ODj28uYsqN-M#ESS?=yX{R<AB{;>B56QF%&;qc`99{HF`%7v&SZPrVBH0R73ecMREn1JT$U#Zugr~e|O#7VMC8{P>vjylm`0Kdz6'
    '3pM{#F4J4%5W&C?B2O>qw+@NltG>Lw>()e(9MK&jvLC1k<duP1XG>xIidN`fsk^0@unbmAbDP6iA|<j|;k4a$4vlmSM&8ioaHK|h'
    'clN$i>B?}cs25c@HXmQ94=AbJ1$^nblm&SNVRWT_9_ZoNAuY_;Tf+t8?JbPZz!{`NT9`g%;MZP|ood)fup(M9(B<B%9+DDI|91BD'
    'FS%_lo#diTwbIf|kJP&IhayX=-HR2rMP1qt#=`+Va7Wfo^Ry_cr(a;kDqW@M`<RkA2@v6#mLoM2U5lI*@QY>P8d0dt#ju5*Jfu9L'
    'VZn7&;Wjg<$F*7_szc$AXj1pc8pEE-XgO^|@WY{%=b4;!lJDA^cB1+iGHme`Y^$WjwlVIF4+ddmpV*_H>q;HGwG=S?<R86!@!{->'
    '?#EFRHt>f*NOOzAzS>6zbz4|9)0W~670hP{=;Gw9GsQiT&o3dHDR2iJVEiOPhZoq;$*0O`h@n3mdst>UI&hRG|6t|LF|9#DHu@u!'
    'JI6E?e{|reP5uGOmatf)Qo$doY&q7JbKodV{z1x?<1wb6kn{dXWy>**UmvM$>wTH;rslS&ICs2ER_O|gi{&cK)lus21;FD4?aCe<'
    'a!PZ31CP$BLk#7E>?wf9s3&(iSF_>Ji^e!+F6<%3W)I1tz{qVyN7S8IJd7fHt05E<%zT!tQimX5qyV1a=N#JxWX8&bO2Q&3Dbx@I'
    'Xii2nYa{ce=HA^Hpcq==T38=gEs+DWd%jAs`I&A_qL8Q8r~R_qnb|!{ZfEmZwMbdO`n*>UR^ktU@S?t6lucogOywmji2c-o{u+;$'
    '3G_0)btfbF-+gT!>cZWYMzK)q7ONLG^O<?%LQ+G?pe_ip+H&;j#nCI&#+s@-bvTsK{t%<&Blw;7Mm~>($Sa*DWvNyI3uw`9Nvh$k'
    'D0Ho0Amf3jMjNVTw!o%Okl939ROLprhBYEs$$wR-6N);l87(MeM)d{hkTtu74!iGYKURZUfmjPc_2%imtrx9ft;kqchp;kPhc%-C'
    '1$HT|{;d;RfL4gq|NXMayL1fzI3CC2F&Eu3=;LCgy`^eqesrv#_RWcgKMwVye$0>h`yyMJCIHvB@)#h#yT6y`RwH9BO<b&3K@X=q'
    'H3a6;#6eR4cN;!4t?}i{4UH3Eu%TQg2Bp1sds~`~sFc|ts?pK5DUKjK{Zbz5p6%u|iNn@F5qP1nNQD=zAp{Z9$RM7NJG-#zqQ4$|'
    '4Ge4+=vo^R{883O?@epo>JqK>CS+*~)PljJes5;rsoDmX?JGOfJ6lnQv@m@TueKtZo0&^lkge0WX$rMXw_eo3@k**?z|-mu8#-TH'
    '3VN5+R5()mgFhx;zEIV?ArvuG1fBDguwGddU%Is7M#OnIuLKL+xC~sUWa+$1HwXugeJ?&M@9U5aKR-HuZq|)T#zNwe&UUrwzD;G='
    '+=~D?!ut7<V~G!zRp(t=aJFgLxvX8xv6tyZfgTNP4*mLkn`L$)M6yAi+tXb69gecsp%1?nthI|;InK<nR@@MNC><lmf)_8S9yNE)'
    'm`bcYff)x-eAa8dqWwR^meddm7!q*G)tI?+=(879@QC08x`dddrVW)HlYNGT!5b%AIC|N;(3r?`8nl=3Qfs->jS-6FErDK01wGOT'
    '{#@ql?X@o+Wk4cHy&JHzx_ohTNsX6@e8;Q%q)X#l8o(~((T~<DW?oQVydiwJGiSa2$l7?B7W2mCawmc#m}9KJ0~yuKD|{OrQc+_?'
    ')eD-I=hDPsNgg<i-BOuQ>16ISP3mbKL7swQ8i8!ALDt^xf$$Z<uSh1skJ#05NJVKe;2VJBeOWOpTuOQqdB50}WDX2nAD;iH@C9DY'
    ')F6Tru?T<<uRb1Pqi%1t;z~mu4lxT1T8!WJ@H_IUNN$tOIExtjG**Ttp)BUy+$PpV?v^B#^cqR%x9-b0HfaJywE6LBf1=G*I1ap?'
    'm4-(lo@eQmg7(R9rTdfy)$33(VT+L`Il-0kc8jndSDC1NhGtoKFPSDL@5dBBZ12G%Ls@ZO<ax48dJ#pB+N(Fdh3e~dV~UU4^1@(p'
    '23`AX?NW*xx48%!r<z)+oe0sMQ^Pgdsmp#`Wl*>3!|;>2rMsm%44`?$Uat0mxDvrzI2F&Gm}*nRu@5EsBXzNORo%{H3U{v-SGqA^'
    '=>XzL9XY~3LB``?AdCf!^<rLJYgWB2mS)qm-)3?EeI>p_wMWVvqvP9R*`<NgmR<Y0yp>_r{nIaB?4dqJlP|SOi0&#Jsq4(QGUdu<'
    'RhCp;I-o|9&3Z^1ez!9$nUF{nFy=={J$e3EC96l1tzgI#W-R(~;zzcyu*jLLXjT~Gan)k+bk?J;MPFAk4ZJrFAqW|(*&Gd^@{}pS'
    'hT!{wJ{gZmJ>q;_r$o0TQ3_fUN9uI-xJqVK(&V}q1)4t3kJJV05j;FC=$OPIfui5EBX#t8xV)`orUI5j0;S!JI*~ohpz$a3&1KPx'
    '2vVjE_Q^u(Kf;Q1m6<LbK!?#*iLSn<3#SHpQJ|xdHXA+Mbcb_oFwXthj|p}>tn*4$@s-2v#(<@j)}wbXE>Ex#gz>cgh6A{tipjfr'
    '+qC?2Wx6zQbP){PYwX14k{>E3HWV=&8N7RO{R&EgS@F5Rn7gHbp`}4!&UwnGQd_4jMGO??1oKWX?-nxVylq49=><agACLZY^)W^1'
    '=`VRWfB>EhPd*mNnf`*OozlA(=ZDzQFVn}O4Z}eg1XfmUJmu3gGlfe5qc#8T#on=$G&}+C94F~?wpwmPfsQz3e)nSk5*3ak={uKZ'
    'TI{|lC&g-O5~PNnO6^@?=A_DHCbzt?KEvKMZ@8*|!J{2D;T;@6lW3A)dAAP1k8wCs_|&q;%GlKKghWdc73)>@F0djy)zb?NA&79`'
    'Y5AXA(7k(!Cg4)Ugtn}&)ivEh{_mo1-#s_!DtRUmk{+~Ik3OhV<zjI|&4Gr1t1lkk1j1Kqrd)_?2tODNbegJeUf<9IV#=lNk*9M*'
    'b#HqlW8!~fpiaX4h)V$<thadSSgSUKqxk^pJ4fnZ_GOXr+*BQcPsO++b!7W8l@D&!hTxC5KA@gsWfZ!&DcTVH*tgl{MC7xf)kzY1'
    '1L+&_<RAHc(`nSTnOCc7*RBmLm-1oZ3C~~W!ig>I&*NHgjXp@AK3<yLmq`iJG0&%~{8;6&i(9NrS?pe=(v@>pU?Tx0%6TRO64;wA'
    '<eEj1?_SB!UnZ7|tx1pyISBfw+W%%|WNgr8WFtW&Mm%T?2^_1cAG#j5(JD&wNPhr8uBZ+bamB!nH0}L%_hp`wuhx0;d^+Um6&UhV'
    '^|PgE^S&(wGULd~U`M)IODPKf(H7@Mf=G-9zOB&#UuyZj?0$f~*M1Dx2;a@)(-#*X&tQH%$#>3ZOWPq~)S7F4fL(upV@xnV;1zdB'
    'z(SlRCF~NNdAf61v>^aPjGO?tI^{~?&S};2d%lq*V&eg{aUjNHJk3D7CIF$ffk2M;KeRIq4F8+Oh^>hudDo+{75%VJ$J#slH2&UF'
    '0MSf0K!<zHT9}i|%@h@~S5}`{R$0?|+|48v)5ksicn!6HYUg^HE@(E~0X~<`3t-HK3tU}MuXwR@HLFky?!C7stGK7)r~A+%_?pSv'
    'X#FO4V+z(PJ^gTv?M=xGD*P&SAL^N86%XvauHo^r%6G22&$BH}1#Od5LAkh;Mo)4}qKeu^&(Q~3@Hr2oHI#ye3bN`5un*H*r5{&;'
    'k!{=8EZv=JE}qwfLeL)64*tiY?3&QtNT41#w&x)+stu!Wno94>gwU)$zHp2lzI^(*yfNjr3669L8yq-^;5Y184e7thu;<^++_p4m'
    'q|?IWvAUOdb6eOsPFHk$a=^1Xwt#T@Dp}lbnAqNu22J$A&_1%-d$=@@eaqbaB)rf*&UziIyM&i!?P?o45xm7Q8=Ja6ILTM(O?CV9'
    'b9WY_sT*0t=@^PyORBf9sQ_P5Mc35vudvV`M6ta}3?FXv2!C790^g%dmpkwt+vFP;(_UEJARN*Tk$L*vvRjunJze&z*c*&PD?X&A'
    'ip&^$Hm|Yt)_(*qpy%FWbz-nz-1oCBNgG-90`Bn~*K4i|vo_PJXY+e&Dr5uC%F>g02Gh=6!K~Q4AzfP^tLu{eS&>z%q;F(=Ybs<T'
    '7)v;|jv=g_?Vf3VYjS(TV80j9(!#Nx5_ox+WW|FicVDJi0dKHdli=@#-rA4fT2rdUWcRXIng^Qf=tULnD>{I|j+?T0$kX}m1$K^M'
    'G;~XnN(CxKtHrBQk8-SP&2Qm{%BLD(iEQ4wlwu;qz@uw%U#1UO+}S-X)9?S0Jlv-J)JIKJ(O5;X;40Hud79l%GF2+?k}U};F;)q#'
    'zRu0=Rg&LzNTM*x28#XzzWs&F*Lj8WWLlF7(-Nkl0Txr&uoL%YncgLH9H%h(o%uD6UPH@Wy|c;_PbDLndC-Nj%i^({pdwo6T$Pbg'
    '8=h|Ws3@0n86g!sSN%+~N^6y%AN~Gc)0+g9dYbct)QKrr>xN3U>C()1&kO1NwApMVsKihuumOFarK{ZolgZ4SN~^uN;<atlwzw3`'
    '_y3sS<{%#@Z8o%?@o{`#&Dq$mN-506W?b=F%a{axl4)z%1mp%<yLupcS|&HD-@o37Dq1TU>yXNBL*?5F#Ai6g5m2m_%iA?6ZLw@m'
    'Raw-euE)XGHI>&IBEa4(hWN+20(S+A-~3UIuN?Zi=GL$cggXuc<ywW-N$soFrGcZm$+0fbk$2dj4jW9Uc^Ig%y-EG6Jo^N-F5V9~'
    'zSN~<+8pXwP8Z?&?x_Me#l=+dSeM`SO8H(&bH{YwrGru6(ZS`hE`?sC_tdJZ!;$AjV`xDizth#*M{`qTx6552Rtp*DU=El}`wY{h'
    'kGzNqxFV0X@%riK<>T&!nXc!ROgSHmEHCC*zucB8WiiBtC+>~2m&t>C=jwLUjg9=l0Bdu{YJUCL+)bYTO*(Iyh(N5WBZBm8hWJHY'
    '%2>C2`gu~5W&(^C#rn|P?~)f@I`_RB^Ym|byPsrGlyTX%O|NV+R&htZPp1XP@9ZhKxs%Us49XpWEu0Xq01W;&uZ<H4WTdCn{f?(Y'
    '-zUq*`||0RMNRT86%bVr0rK&_w|8=B!3A^~1{`++vb?=jHwJ7R>NUCkUMz~~x?%UCf{v(ua{SI3UX#gr&Fn-3sSZhw)d9i9(?8o<'
    'xG1y^ki`ItQpakB|Fl4JD;Dw&J<8l~S}d4mdPyQS)=!wVroaCF7bQAWtZ>LT5Br%%>!P0&4CE^|(lX(oFS&dArDTZxYB+%%`1Yz;'
    'hN>p!o-ce$!QU%QtQ^0yYsvDyu8l*$&1+y^CXPFvewG*JG+oXsx}<j^fR3Ofb#lN{y7sU`CB1xUHlk1nA7YqzqPl&1w=^!wU*Sc}'
    ')`@EGeUu6_b3?nLE)5l64=ZJY3z}W8<`%uEpoiXA(P+9{y=l1Jm|{nI<@OLqm6@-}GTn>=&w(heUFRe*ykw2pmPR>zhalG;C~y#)'
    'DJtV>-s1K#JNMbZYe@&R>W@`M{T1Gr3+*WB*e*?7R7;tWCi!%#>t0*Zydjo`G!J;kSb9CowltN~`}y>-lvVSp4TV1(`daQD?KUm$'
    'D|$Pt2@jTCU>pMo>i}`*)WD-xPXD4C2_9^<+PZX)`?#2GX)0%1q2HdhX%U+#Dx>WH{XfgV1#Bchf+ra99@I7Pnil#UQcym(EP)z1'
    ')^N$~#uTf0fX*9lsVs*iYGmI(m@Y627&x&3xHN2Vq8h@l>sRh|`|e54J+N;G4U6AbrU`_LqYEm}FG@b0S6Ss!f*I3B)X9PEe6qCu'
    '^@gyaq_rH-LQ>A{#ya%I&=0eGj5%P^1?N3Gq@ry95K($MH~-_${_<raBTy_NI`et3b~hP%4b7$Bm>I6yYd3}?%G5o>{jBcajx7<F'
    '_Qvwkg<3<Q*YrL03)_nl9qCnJEemgMo4;;MvHD(y&Plbly=|t%Ln)(J`|ZmE_pFx9?nZ(K8(5L2S-QM#8=&R)q86^Xx;%uXis>w)'
    'p0xt{aVwzB=klt4(cJ9xpfb!jIef8CWvkrW&Q>mk30hzwP;g4p980k-rI3&iXf{<gy&)735%BI$SMM@Su0v&`rKvjJ>!g&9FT)VW'
    'A$^#kjTHoIiZCGfkUqE+e87(Fb!hTD{cM`RABR+;IXUZ`Q0uQcc9S54x!#Go1+MGH@gTpEA|m5~74iPiWoZcUOLF$&!y)$nCy8p;'
    'z{oBvweFRPc|P6qV)>XuDeC0>#Ta%Rhau1D3wP-dHLHceTv>TjK*O#MYeowivS-OmHJ!Os&1``q8it=tOzsdhtA)ipB?TuqHmH+Z'
    'h}B8Xl2!3F@6t7(0Ygvzps1#_^3xDCtA#;1mzIdzux7L%AEjL0tec=tZXt9Z@)PuxZBQq-5Sac?9?cq4vxcZy4Gi8m&I-D5wLzWS'
    'LTLXbgRZv?>f{ze-&!ThrVeXH3!*_TskS1UxKzz-f!P0p4^kSesEL}@!k{<|+YEUd){GX!lczj%;}A8gh0*srZlk|-VhgBE%^a3k'
    '&2Y$?-9X{fLQT<7tA5>&)u2`YMnlbFiF&NVn$dz_yrf#r@b#?2n$dy+YlA9p!<vzwsHbIqo$wWho?<8B!5aYI;0q23-mO*!hKkK3'
    '!I_+1RL}u!x1Xq2<m)oMr}>M95JaeN$pt@r*Emx(r4orl0!826C+dOu+APv+=fX^?E-ko-%LXUvQTi&K&(lR43V+CL`xEsB{np&c'
    '8_QPVkb;VJfTup8FRT2{+_a(a$2=)<a$)_WPGDoPWHmZ8a3Q;8_4xc|k}hE-qz*lts`c%C=-+f|{S>s6hdIZ{mNzV_q>n|3&G3c*'
    'Vm#E`V0eF?Orc0ZD?TmhL7kIBIo(A%H#us+A%LJM>l58G!uE4%ma~-_U3DUYglz`R6ZhdKv$bh!y&ngj=Xy?bL+H%R<@qOHljOb^'
    '5oF}oc?js!h+129=wUb;X^CRN?-X8<R`iSHkU)(FT4os3%XoL8XTDD55f(76xFt!X#sL<CPps!`89Ygck+sjUnF76XufCI-$XHvK'
    'ca{Kx{<u%<-cN;-Vk?KBZu&?O7zQ7~j5L3si%#z&C%Q><kYuoyX9M8|zI|u8nF3$rsZ7CUU0QIVPT4QiNvN(j*+96_h+`hzA=z6l'
    '(Wq=7+}OA86Q&t^WtI1eU`rCDf>29E{eezqrPChzao~scJs4OUKJwXP^}u)54Q-`tOQd9|B}CV&vzb|~(q&x=Zp;hAkf$_(mG|Ve'
    'JpX*gm&_p*rR9O)Jv%gGnVpCtwXI@+e`Y2IcFgL~^Pz)jZ-}Gg2WC?0s0gojxpQnDWG2FdgXYl=(&~>vLi0Ns!eimdk9LB!<UWxG'
    '@mTBON50V?%radyK|CI^_55hnUo$h?F}Q5rkBvQArvQ>mv3c@<6`Y0``_v@^pP%nF_0#Hb9B@$?T%WJ$jlR+~fuXC-2UM}k8~CQN'
    '!8oFg(G#oso~|iThhueZd7|p`2eWkNM>L9t7>}r%cA^US2h|LVw>B7${E_BLElo{l6Rhqv#5mURjh+N}X_y@wjAP%o&x<}PE$6VH'
    'P>17~y0RyF(g0JuwN#m8dDf3XBh)?}&br74=yMZ{<G8L>9zxsw(a2Xr<+`!)c;H(kMpzZTVYzWBK?D}Tx68gy48~(xF-0EekRUTR'
    'cg7(+AEP){;9LEKCo|d)uS1-3=NRNI#{-|R-IceY=XoJ#3~%{)|7ad3j`7T1)Z+v}Z-uf;794HXp(k^KfxQ(zJKuiuC@+F3zx{^I'
    'O(XgN4|$RkKy@!MH?Y**5FSm|>y2pP6-OXD9!s_)VekM2{}bK8I<3k{+JkIM!#6F~%y4V8m`&5HS|>BU#V?C>Qts}}7HD+8#*@p$'
    '(9S*4{kGFt^~el%NPJ6TEp7Yxl*T5X*O{BgZHXSdrKupsO{aF=QHNj$TJqF=$jrhK?nS*|5Zh|vceE%M#p4v0aY&g-*Ebxn;mJdG'
    'ifuE+3w$rMBD6J_b=dv57X$&<Uv$s-m4Vf4{q+KMrg8Gt>SAMbvoJHO7WPv5?^Q}0SHHsY0=OX2B16ZE@%F5A2m#P!3R+>UDY*BT'
    'NVk{XHH(;Tf;?SR=eS-ma`_tx5Qy~E3}|m{f)2{{Xt9wJO0H~8VxWJr{A@VpZ3r3IY0vYPU(}-_vu&%T<h!TqyKng+{n0!=bes-v'
    'Bv3$KH+)lnEZpYOjS*_!7Tt(m+3%f9=rOX^EIgNvZ9ytNp}%Pye4Wl@sJ!etDSD2f4mdOiSY3N7{mMhyAh#r_gmw&J(5${S{C-^V'
    'HjnJwZ;JA<<C?pdFdBxjuESovXwDUVO`7AbN@ABe#K|V02K72odni^(MTJBKb}hR8RbHf5s8_?AK)FMe9RGfIZvplO*&AK4T$=Ty'
    '%Op?pC67gHOH(=f9QHtI{i{69eQ5W0KHnAPWZ9(^hbPhf<E!*G#d)VXlv!-xad2>L?G;PMt+vD(3K*V1Ke0zP@J+Nf4{J&=5iNtB'
    '=#ixNNuI2VHVovGHDqb)F{C~C#%OG}c4NTuSkH-`NP4%>d(>fo1@lnvg#p7gl#0{5*xk!k#m=6L_mgK5AxR@fCwdC$x?0}S^iM+o'
    '5#XT3iE1e9-B&a=R)@kLk4E<1nDVB{WKlqAsigu>K0blH2Hikq=`v|U;Ro91s}92TjMg{s?)D;rguNFnc^I^VzJEDcyA&`~q&&H{'
    '8a`7sjnNQ5@DRj_>LQ%Ur@v?daL0TLRTJS=naZQ?pyD1=vvZW{gFllj(!;2}HVz0aV9|CLZl$Iea`oeaAL-b|9uqQ)dt*&l)>Pod'
    '9z7bJ)Q5hSa*<ma_i|~$`LsBGVh{Y>l+`0ntu%xnf(Vn&*N5_9kXb#=V61lbv&1TWI&=+a!L^Bm+L(kx*MJ%fw_gHyvGWqfaIi+&'
    'iPVr5jtOpAR1dK6*&%Co1NHpc=ET||YE}zVD-~zvE8IROy+{pd;B+TvEls#o&1`{Vvform?hrMrhQVqtxG<vQ5H+iYK@Dj|FJ@F_'
    'sEL|Y!$#_rly)|r{-JAgqvqGxc&HD4EHgv<C^cEL^VjD(?~{&kQPkFoy0IXP;{n$5fQ{IHWaewWZmjHVBtU|%F(ewpLf12C>dT(N'
    'o?ap(X-*oFfn&93y=lm(dq2)pA=MZbdTka-|90Ip$c@<ctoKf7n1}GSbd&I-){QFK=B@GBxo_}wl6h|LPMhhJ_p}^a@11*jzG1^C'
    '@5w|e6aP`Bk0?1*$&oG|+s!ovY$QN}=D1(04F*~)PV5GlL(@i9tXKAUwmqLNxklVlz{HW(h}!MS3z|=82pM<}Xrk}6+ELigjJ%K&'
    'juKiDC~hacR*#J5=70RzU+dDr57tFhfJyjkb-s8~-oRe54TL$yCk@OI=9}dg(*$s0G`1J^u|)hiO)~YaTT}2)gf-sR>Wgu2!HJFy'
    'd^qZ}OfGPKF3p!Vg!di{P+qIkzf&v<H33}r;LGs3_Dh$2F--s;JlMK@txhWU?lQW)slyP5%Jhjbr+A%U&9x25w$kYMzo?<%FV@5`'
    'rc}!0R?CFRbx1byd`T<AAL$iyiG@Uml%bV$9AiaA%9>WUHOi7ivCp{V!0v;Yn>CNUwG=Qk&IJsrpwRR>gt7FPU!6-1X|Idbswh*3'
    'AOc$;K%o09=If#fJeVeD{a<o0D#<eMO7#{ENfd@uK*484ArCN39Ri5J)4R}L-z<Hsin(zq!Fc+fUaBKNTpWkF8p5NINPQYCO$cLZ'
    'ngHA=(y|Y<$6T=x8UkL9sh|b~dq#?zY0VpJonV&tX30fv8_+-UK+6H<q2J8YoYtKi0zQm`(B>Yy5Oo#3Y3oW5wm$Kpdc$+R`U_qd'
    '>-DJ`k;)^1(GY@&LSOSoTaHu$(qHg+`U$*|?rTWCQ<oCV(2MlhsZs{taYY+~@7o&kx$C!<85ks63YbxiLF0$XNB#(B6hvAxc%@F)'
    '#j0oma5=F87dBI?g;^+|p#&3$o_)Rn7HRkr*g&{rI^qzn?nva4@2|$Cym&aEc_v_JetBBh2I`PN#lF@Pd*0?c?N#DHYXY6piO9{#'
    'X(_>YG<yn+l*94*`~SwH^6O&CN0GT_XxZH2DC@gBBv3Tc4-{P!<?7BZx7>hU0ffs9jr4O>|AIFRwHmnQQqA=ZY6u|4kv0g9x`mN8'
    '0lBf>nWO3%&0X3+xMBU0aNL`+25cbQXgIbnLTLLdHqe&xJ#P?2wlRm=fTn31`dEOBHFx+ZoP6bg+XnE_OchRWaR>q@rqKEt0tjkl'
    'A&0R(mMv6=1ZwPSle8uSZcGyhHyC)DM{b_X`5xK;T+g?S0H5AsJ~t_jbhnf*7Z?Ou%iPi_7VJ>#5d0xtxYI-0N>{C=VqUaruv?P6'
    'QOqwogfQ_ocWK$;J28QVXa#^u9^c8_C6}4ga#l5vZD}GFBipCe_+kYk)s6yiFD~#g$_a3eu1&t&xp*v6(~Ec`nAIQ<cJ8mSlQ}m#'
    'yE_-@3N2?NK?FGNfB+pG<wgxewRzc05}_#8^1=7@DwWQ))kp5cym-KkMnGx1Z*fzVZ8`Mg0v}-+<y8F-UBGY4P1>;garthJLWSd#'
    'cV0<ZOn=yODRj#tEs=oEJ7rS6Z1dNTqeB>5ctj%!ZRR==0a6VKKwWoVnwzw3LmLSmY`+95z%ffcNlGUpy|}<>!ByZs?cAsH^qzD6'
    'hJqI8ShIkS(dk!{C5?PH27gTheGPn$bXQedirttu_6D|T;uCe6E~`c5U^`I(`?dn`y%KKfUe}EQYD*UV(P>)3@6OaX@P3Mjgtqbc'
    '+<nT@&+g?rQE#j|{{Z9Tm!fGo;7(M)w8eg^-o#F2f`g--4Z0T>cwFawK)a<d$?0UhpWw+@ADRrO>ObscnHE`lxn9&854rXR@DNrR'
    'N?1;4*!?(^<U@T>kIOO6a~*ac60e5>11{F5?Nz!lnI4Q|t#q1bsPd^yXB}`ij*}ikZBF%(d)jho2-xx)X=CRy@tXTpReOca6!;CI'
    '&31HhIA4)sMA@F6=tf7w;fN~rc%A6Xd{NcE<c0QC!{QwF?B~VOdDnUgDq-Jds&~yRc*SZ3x^czp+exMEESV;281s<c^(&lc)|7i<'
    'nnL=37`|R(M7(ot9uj=*x-nuSeX(??b(fln(?EN1#cKs(L~yZ|7VH$Z8zXjT8|MgL(*+Jiw?{}e5>&!IE<M*SlD1>(#uTehi3!Ac'
    'IxU==_o77C-7`Hi&)v^KFDmGmUTyG{9tYmV+yT2W#cGvOb6CdzI7fZkHo#6C2Fl{P1gW5uPtqoc2a(66xKnlh^=3J1*8W}E3&P=u'
    'J%xG^dudj4)$`WS3y1L6ru-pI1es+c-Hmy0yntnlQ+4$v&$n)kAa-NG(g@LM?SX8$p6{N*j-x{gDyD+YsrvSMDPxj(GIt0d=-cpA'
    '{fEJ*Rff}5ljc@il0-^Z%ukQ(DdK9~Zk4zZFS3S^PSph)%1#X{v=j^-4!GWNs+LSIEBTbJ+7KJ(0fyzm_qC8^YI$RDoWiAv!%PX+'
    '!Dz_LlcEVcssWCbixsH{Y4LB<1d=XI92QtktwmJo(_`;p+Ka$w2u~;>UxNJpUsg|lTkf1c{lY~jJR~#*&yzX|0pDhj7KqbiAw^~G'
    'JEWolMbV|?N`_?fv`o7+ZI*=gfkGUXP1ab<pLR%~Xl>(E?a&I#%yy)AP4s}R8zUC`2DmdSVwPhAGs$ON+KZ(+2AV^3#+UGUm$xDK'
    'RCPO5+rH;TJ}ENIwM%=of6-I5HGEo{RhqOR_|edo1jZ)NqvH=aV~$$X2JvYz+c~8zmzMJ2GNs0F(g~+&ZAd<cT*ual<KiBMsp=4X'
    'Iy^f)wg<l@9koB>Ik--YSYMkkP2O7W)qPUA`U%^UDII8&!&_Lx_Gh!4Eqfz@5<^>Zz6&smevH_WULE5`t@EpNX7U0`J^eTi0Qp0U'
    'kL;Nhc|Y2AyqQ9ok!=yQE??k9Ih`%wq_7*4kD?yPK2^^-M`?DGl&kg-$VLL@wzTnmst$V2usYpvyRlGO)R;506PD%WtdKAHPc2|0'
    'foC6J8uj$t`gNE+{gSb%&Ju+1HOf9*mxOsH7(;FBG;Bo2(3|!ZOpT<wqT=dnO~~|kz|QQ#Zc1>&WarXk@>yLKGBr)Hb@g0&5Wyls'
    'sPbG6noP3#`8T3O4=vj7?OmJ|U#*Xbt*I&-schrDK<${nG|MFjb%eV;UFBnyAG97IstgUYgvJFG<)2HZ{76fx-F8qM&wqAq-%nO)'
    'U!~*D?#sSe7x}gnl?ha4)Nvy5DxI#%B-x&(a#~WY2Ml61bGnhN(nFPwx*I+p(tPsOY)@0Uk;;WV*A+)HE>B9gdbcq23S+%O-y_Cm'
    '6>nki3Vb&%9M2egxxA6^d$g`w?Q`iWZ%Z7TDKnY-$l!8TmA5nK!p@3JM#*{r<yUyPPRKIUwWCX^&*_?7r9;Xb+vBOgQ(b1XC$Ru%'
    'k3%+5pt*%}sw;|@Kdit1?_llTRCBDJN<!hrRUo8*?w#b*uOhOGl`BRHr3E;oYW1nE6zYwSzY1h#lFc~qacnQ#m=16G{kY;|#Rtvx'
    '%woFcm$4rg{3wL7)u}G6el$4mnopV8PQ)Js;~=nQ(&nVOQa|nw!qDf$>C)COR=%eW;p6=JP!SlGy*2b#U;}>;g<~kBp6a^f1-@)e'
    'pxyxoHajfwWT~Tony?VGFtvU0E~BE74W#V_x}v03HV#a3N5`BE0d)h~hC5Z|L}5&;CIB~J{!}6GDk(7VwgI?tXt@K<!FepJs_z}s'
    'j?1YUCOKNm4X47IN_%2yZ>D&0=tX0D#h^w^QwMG%K+;IssoEPkLhHDz90Ca1Q9f0pHAhYhJ?gYpY_COnC0L8bH^0ao0*Ht+Otl{('
    'uV_9cZ<?D0FR~>G#`L^_UU$%VI&gqnlT>P`_u@&#f^O^en%x+%JX&+A%8<&f%d#6&tkwov>g(jLvM@^sVyG=uZLYMnQ{Qhh#go>j'
    'Qv}tdyh`q136#g&TQUyD&<zyS2Q>z4zM3pc9Ri1$c^S0@x|i+j!OP&RLkdWrR_%7~;XpMGBOGDlIxkAD^lwjv=-7&m2zq78ueCCF'
    'FDhUvf1ZA@3fwz;|KI=f%fd{){Z?bp>eWogP|*htTj15rx8IazzQc3sH{X8C^Qqilut_+oG8zSHq3RUo9XY*5+tg2wcJ`e}gRufK'
    'Egm+fyv*9A8m<Gybh4OClH6Xd6KOE5z-Z9=ke?)7x<NSb+LrqvU1l{@!*!s(s(#8Ssvf=dq75!T{lsdrhw&fHe71B?=eG&N!ALux'
    'Pg(`iG}pqZIwVZEaTM@L?bfW;rKxt_+^AcqUR36i)S(3!l`mhuo1_h;%b^;Ku)U};X3%D6Bf-On3mde!Aa-=VENH{L4n2%7*nfZG'
    '`(B^_Zm+PJA~NG(sE^Grw|U5liA=@oWr>XhFOt_Z&@w<@e7b&IXGIB1!44@Xk6NNY1#~}&>G;~EfEkYTdF-JOeCZ~pLkcRO&Kyus'
    '@sOF?%{p@k54-MM6#1kYg;hCE_3<1Ms8MVym>t8ytk!KPd~8Z8->cJ`$L>YF2o{-qTYJICXPca@7jxCDYp9yZ%i<`pN#{jQmlF+z'
    'r5_$C2PUFlZ=M>fL*?5_@}*DruyVY2W70NzZlu9D0x;k+OIGV;>$syIZ;*~ygzx`a+J1xTMH^gxw#WAHCn@YJ%nA-!IuWR!4loJ_'
    'G9XiWf0^*2+wMew<m!(geOlRqIxBT79Fiz3bOSYL-0;AUm#gBvH5H1kJminOjP<C~LsvC?BZV^9<cADa2jKrvzG29*OqFXAuz0L6'
    'x@D{;Pye#`3AST}ER+&Z7(y8U*Me56On9d_3wNVoa{%R;bdi^T`s{eu&#-JDpVAdhly)LS4(*+IWW+2Mm|rLEYRk4noGFWJ`J%r$'
    '7Qp>XPjJ+fU`Cu{pY7T8O(?Q1<vZ10XImQNV$WV%J&&0Cstvs%w4Akmu%7iN@F>F;m1qb%z(ZSsJa|!X>Cy(u9V(YDrLuG`*;u0N'
    'I}t@{qr^gE)4n9L$>-#DRh7wesVZw5pfrd-frZS)4RyF&+ViAip}xb}OTOUhhvh7hN~J%YZqy&Cfnk7gQZq@*YSo55wgm>tZmg6v'
    '!o4U?ZjSA>n(0$#JhLUqmjMoTPazc3Dj1wJ+rW<p^biatb$M>E0y%Rj_-tp}e#!oLZ$9TyGY$0IgXUjtt(xp6neQIMQB~H>$glDA'
    'I=IU|?;=%H{j~dvUgKO^=DS1cu?Wt()&5+jPyek<YC5sga~x+@SWIIAMKx(d@FRRE!KWJeO;KXywIP7u8B8FC)M{St%77$Ub!p<D'
    'BLEzxNr}w$q14<EK#Z^y1q4+?igcM^n$%Lnj4dWmn-h|arAq-rM=ii`g>9MaW@h)TSttD%v141Dc#-AHQ(v#9q#Z}9SahZi&)=I#'
    '_1FZk@HT+v|C#zZzlKzj-z4R<7g1zLB<jR69YPU9MPN-zCN)`B%XednjTJj0*Km=-hU8=BdZsSW-&WJ9h&zNL^tn(amokdvrc^@^'
    'fqDPgiB+7H9w2W+<=gyXwkcg6Z9X&v5m=!=)0Nr7<t;5U)S>dn%IABLJtpPSA&9`P_1P)+4{K*~ZLhkS;>i~>gt91P@G*Zd4!0W<'
    'tgbHr8@i`*y62@f?l96$@YE_T-f-}?sJ@!c=X7hbNMlB<(v20P&F6S7-SY!K#=afon+Zo_m8d7bnNInU%G0&v24b5`IQB7(!aZZh'
    '5>M}T-J}sz6R`&csZnbrzC~=N#4th3+S65$t28eXN1e!xNi_u2#5mKllo#pZ#x#L&L(VqNbOq(S$XCmxEZv>*ZE29B`t6ynqF@b}'
    '8s&~MPd7m%q5%|D&vfp8R(x)C6FLzf0}MCMbVW(sc^@T{WY%hUY)M0dqpR;TU1d=W)`@rYOWGCQ!q6*>^a@@L#A>bS33t;d7iekl'
    '9p%<hv)S)Ne13Rs9_blmk-BODX$KkjwiJf-eNUae{mm3uCJF0Wp&5^In%=ld8Qr+zZ9Brsq3Wz9%T~{0OOi_IGhjXNNZ#Q4B6Bj<'
    'Pw=C$o~Jw0H5|R@QIhm-<EBsss!V5Bx)nW>o?`cUnLtsr6M<b0Y%&6f1E<mz(LGQ@2!N*o0T|%`s(b)`SngaTb4S-?d#Z@~%=ndB'
    'Jt<_;vdX%S2DT=OAdR3vkR!X9$r8EzanZT{bLkKd?0xxJSwfS}k?SXjK!kZU1o%FFhVQFRHaC+*NXN=oY7{>y)0?CXh0P-}V53#T'
    'WWX+dlU_uCTr39=i?j*tdD&nLJ0xf=*DoThjmSI^Ui9iP9)<xH4Z-FXbCtvJRUHaD<lIo$*rm=)djIXOCXON*QW7VD60u5f!KO^_'
    'u-Kh_`z!ZFu!%`mPBSv(j(naxeEX~K|FK@$Nb<P08R9ToU><chapo^|DMCDj@O()nUpVLPn$W#-tR*A^0a!L#@;VJcK%fA4NQEb`'
    'CLl9ZW`r?rmZvD#h9Cg7{O-kv6B!Jo+3K+g{4tz<Dfj&Wq_7v8JA{1F1_Qo`?_Rt;hp)LsdOK@F@I7qufPaAWiOfk8haiGe&BmYB'
    '5|VWYzHjqz_70QVpAt-wFo<($;B<2S?#0ntdL@2Ha#-ELsiJNSSlXNy?BSITr*@ZBxw|K$rWGa%n<<pxCrV`Y1#vsWhu0vFE)5(l'
    '(g^P01Qth<d0K+gQp9lJ_wL3184flj<%6kyaw%e1uY%d*5or!zU5XeED&BJ#^<IV@%lkB2!U;)wo8Fs@DnQSrhfzo;s1WxZSce3N'
    'J?ML?9=tc%LS{e4r34aj>hb=C^`bpDO#tRd<uO>guIAOEpOLMJA~>oAsY{(LtDU@fFwiRK#stcRXF$2JoK33b&RcU=<jaj{7)9D4'
    'y{G=gTOPF0UwI5}P=f^<U*G=nF`3H*zMHYP$+lF;j<qnUR%B%xI1xOi3IvVvC+W9;Zyy5j%zdUI4cY^Zvo}-BIQ3TwbTG6fGvGO`'
    'Li)o-vL6@t2+DQ>$H(%lnmn3b=C`Fm%oc{nQ_?ah{Qe(lUlPfW>85PVj{Ci?G^NSCxibzS0D4~o01Hf2Hu?73X+H}{PN$n0i^IrX'
    '9E-{2x8K0Iz=m*Xwk3=7(AUDl$ME&{-<Im%@pWYhxwt>D<;A0P*>v+V+fyMr(n_PdO9eRu0I|J0jK_cb%elGP@@l?Lwx?5G^QJbz'
    'vYTY1DQ-^{(V=}yY1F8=NwPj>Yhs9=Rr8Fg@PVo1S+sL-X;>@p?Db((?Au>1(|-14thkXTa`YDuIV@e7YB}$h>(<0@=y|qX(}=Li'
    '9?}iD%`}K{_V?bd>3{$2e7R9tds($570ZXdHd{SM^f)g~HQy+*XBk*w^z@|~t0AJ2E~{nG!EiM6W4fIYz@ASpNh$h{IwarM+{3u$'
    'xBpuj$^-4(X{Z1#mHj}Mq__3`&!wxp<`5J5Z+|wyTQ83^q5UJ}Yd;55lxN?5`|#~I@CJ95KA5~lgxX#XJ$2GC|Mu?y^}kEt$V4#R'
    'mWNQE;U&80;(kldgVe{ZqPBC`$EP5jN*~g1IoneyJG4bdO`$52T3oKujk0@&p;yok@&N{bixi$&`;Fk4WJ<?cw+9!Ep_!_DOcooL'
    '_!S;kSEziAMkE*7tES(7p72%eKeMow+d1|s=*&L8paEK#Nu0G|Jo2FsE?jQ&Qak1`b*VU}J1!tNxQ8~_okPT`QVzausGnA!OS>ap'
    'lY-#{;UkB?++K&XU-{dc&*-dWTUr>(tYfTMAF0jIg6=<S0$WAYoB;xh+*P@%f5GFSTkzNpZf2(AW3U?+ygwT0gN&#}lVQ!>2Eq+P'
    '`v@bNSt}o_FYer{p8yHE<%I-}Po&GztWX#&1x#G$AM@-PEkp9xhpAq!J4&HRPrvuL^T~X*x&{sn`)u6r#x=01Zzk!ES<ZH@<TB|G'
    'TM{te)phZYoNS=z+bXL`pr~*T6x1E^or~&=Sy2rEdnj9zFsG;1J90DT1!V?F>unA>l7i7SsgLacnwpnKFV#YQFF_@=EySK}E}u=4'
    '>6#{PtfdzFbu0Y>tE~>HC{Iz^AU_zEdP^xr%QX(`V$61q&DyLsqKcL>J=a~WYs`zv-Roq9y)~JD$n^g<(c|gQv*be<dodc}xo)bx'
    'DY5+oMeLTcph!Uhe1R-?&oMY%c4-S7Dv;K0Z_H{}z8O!y?4CaTlBcxh+N37Cr-@Coq9YZJXwhG~Ntv;jZ1;2~k<YX;xi!@a$0|(c'
    'xl3~cM}hFWwOXOPwj^1xv5M*1mV8-~<xDd7Io*t_0J>TTU@%lZ{jJ%Bi3iCLHe3!$(}`ONPbG9qXekATrM_OoLVZH@6m%jpr3D-+'
    'O?EE0ySF9DifIjcv<hn0!bv30^VIAdqQxvq^D7K{39Vnch&A(BX7nzHlidSppEu8?T4B`r{tMXVaX$y}OLi`kireD(bhyj&Sa%2P'
    '=-!&N$g50lAtRUXf7eS`L78R5t$o46{Pa8dY$O;!G=u<X@*Mz=OCIvk{Qftqw5FFUMbVuxP}o6|*ZG!~mRbrB41EOxQ`}dp<g>g#'
    '?+fUPbRqy^(hVT3_>|xN{6GJinGxD7>umA73_x@sR2H|L??XQU0vHuQ058+iKYah2TaK09rb{IR64o~kIA^5$uR0WVRNs;>_bf@9'
    'K$t_U2ZHIf#r)<rPrv`2=_ai7VqAR?JQl(Ba(Sv$T4CCy1xC{qxGZ)_(&asz5vLszph!y=o%UH$U=V79A<j?Rhr)OC=^xO4C0q}y'
    'DPTOs&?G*LX7S1`1qg;^xCc&unyh#rqon{DYxzXfkWBycuhab7pI80)$1Gh+f%cP!p1Kx8CLk_?-~UE)ArlXKhnTC>fJEHjTqQLA'
    '+){vqnoo>(<SN;>KQGPqze&~Zo3tN$A^S8#n)8}*lU4&VZE<2<KPx7@dqco19wsjUNH$(&QV;q@khCvE90Xbz7>>M>d?f$**Tk5t'
    'g@jtS7-1Y#H{bqzY0A`Tw323eNst<9U17{|P{NRfaR>smkkn;CKB)_mbW@apeXTJ(*-sbg_rKwL3UX=R*f<RIIWg{gDH)(_L%>F#'
    'XD`B?PsyvfNzC%r^kaYy?Ze`LrZmG_TWH7FGh>O!NH?zAs+9cq|Fg&@-~PPrZmuL|atEp199EraFd$E@JIihi&{)d@b_tHm)KrgP'
    'v=ks?%^cQ)<-0gZ%Kj{NTVgzv5uo;-SdxAzwfz0>)I$z)ISR%&mv*kFQr{Ne|HIsEtYj6Bn~AWf4UMI9J<R>){`=1>d1rRM|G)Cx'
    'y@Q>iH}^}Xe5w;<m_HozDfC45yX-cFm&`g0@KwUvz`35ky_TusstJTU9$=;K{Ls2|pWsyMt?7`88YwDv^Yvd1T#mNcy0US6k7$_f'
    'T#t4)5|>#e(@9RNt%#&NGC^bl&$s1<Q-9fA@{nQ0s-=kGOQ<Koo$Hzh_nL?SOq<W=dKSC^U!?QzKd0aRr&d5xmgy};!f>oLpw<xY'
    '=IRKwrGTMlymLJ>ep;-GvI&GciUPeU1}n`?Pm9dRUGw&)NLf<XKxATDhw785q{dtw3V%%RMc_k=Iw^0HseCFP(q06}z~-OE=j970'
    '9kn{a>qG*7pw1(JM3<RJp6(Kd0D^X5&JSxhb@;N_Ab{@3K-(49j#4<e-MK6>$aZ6b4Y{}rtU9x^Kj1`sqYrB%^6(P+z-HHp1VIR`'
    'EN$o5MXr{}=Em~dwp7o9(MWzD)c(R{vdZt|vOU~0$yVIHmm${7Hx@s(BzZEI4M(;?W4Zei55(&)yekZ7MezJcd-RmLqc#`~M}wFd'
    'KH^v6iVI9vc9{vhA$e-=^)pSNYM|T^xil}F!zaaES{9#+eoV2kUWxnTNxp6Z<&KrhR=HZHH#7+3kVHlL906x#rjX&<4z#dkFt#N@'
    'B|N<@Hc^wz%-3zGe0_E=)Q$Qg<D)yIq5?(HKP60O<#V`a&@GZ~T=AjeC7&lNvs^cUawFw>wwxAlWYVP-r)3{d4-#XVT-ARaT5(zn'
    '5uY(PH%S|U&-4GnM{C|&z&F|tDN2bJTzhfFYwmg0=l&jFB_p@g$J<Cy34J28*^`-Eae;fclwvfOXrOq4MX}p|s9usvX{&*Gi@m%+'
    '5!!%UPuoMJZY0WL-G<87+K;^U1~8TQxpT`lMP;<Ep<VhaT|wo><gJ4DmL%x?g!DB4F{mXQ!I*~@v5{a!@NCC25yJus&V5hi!pY9w'
    's(|v@W{ONn0;+33h#HiHWaeJ}x?<fl74%gwP{C^MNVE}!1_}-7)FUq%q(dt(R3J<&?Nw!iYe|Jg3gaLql~<+ab|MNLDs-gKG*2C@'
    '6I1X=!I--o-V}MwbZG_JlE&omFi*Zp*VsI9Kdu5}3V4_#AC~F7x@q8@7{C#9BmkzXV3Sqps%Cd%3fB7bP-LfH&7BO_(<ZYU2`ZvB'
    'hw;ejtZfcw-IfszwAR!imlRgg)PFaoV68d2nmRXkRoPT*H>O~%zko{yG9gQxw$+cTfYxHbtxIW;4cMU-s5KZ+N6#$eJKWSmFRE~@'
    '$3V@EEGh?Eb%9!cSR$1XuuMdq9QNZB@U#wtp%rlM+>0t)YcYuFZfb67rb{c(zI7vNo6p;3)`=)o>n}i+yt`{F*QFJxbr%i@q#rDY'
    'P>9wTe2uK$t(@F<A_~>Ig4w9mhhjBrs=gCZsMb~(DD*CIpm)7IYE5~bUBF#6XRx|41>3g`*L|HViWcie2=(o|h86&GRt>ikQK)^>'
    'MtmP`8m3DtQ0pk5p^fA&ZFAR+DHyeM`r>d*?FUIO9*Pc$<6_tg5D;dWZ&h*G1~TyqxQ=tmj}pvuP^ckfe2!iUfDt{)&2DE27%c^R'
    'Yfx(jgsQO*#m-d%Z>J6k5NH3V*8b2EL-N9<2pJNx$EOiSq7PG3gpBlop^{$Q(Su4IlC4j}0|CWUX3)2(O92w;^T2}BX@L{3ZAiA3'
    '=uoXlC6gk@KJckoBsoXqTN5d$ncs(F8Tm3j;C>B3fR+;53U&&Zqm}|>sCo0LaKA`Pxy5~o8DKX?sHc_6srIs<Dd2_xV5AQMed;5b'
    '`z+^$Ll6+^lT!Wlk(E$~WZU|Z%J}xbCYZwsYxm7fCN!%9TkB2QvZ<kwts(k;kf~$ZhSJ>VfB-ebGb5!o0vm!I>s{%{NCr31j;KSj'
    'wU7^>N>@x%B-bI?_Tm^}mF9N#|5NsEy^SPUn&4mITkSq5ntmglkBYk@bSp^_nHlI86X`*^NV+SXbVW)}J?MwQV7CSs4A9ux2DUnT'
    'dbc;RDC`y*C=7b4>qQYjWB<kWFWK{b$K2iA>5R+)1lch=pBc^VemQmy^Vg;YM#cZAsxjLJR#4o%H6%e=JXEJv+}Vn5C_*%|&nA36'
    'v{@{TLlB_(!RY}cv}JYiVNu?it`E>q^MrBl*@9;Is98Zvx*Na<+N+=AG%cZhB<ql=mG6_evR$>I2+{9*9#pOCb-K}191nq7<~~I@'
    'R+&9qvjhR!>1Yrxxs%z9jnp9litNwPIPzwj-XZyhB1DT5uLh1}*+_Z6njpZ|KFmWW^Ade4X^{kJnLmeqA=xv{Oria(CIPa&C!|(F'
    'TPQU_fR--QV?ui_kIZX=0L?5G`)`XBPZTid(z;*UORybe1Lfv(m?zXU+g^ajItWCRG=hO19g-`G5Y7Jcu`2)7mfcW<XbZr3`*C`^'
    ')b3po1n37mkDW0s9Xu`aSx*2XXvfB(`DrrGVY$Pl0EsnUFL3O%D4_b>I%H~&aB6>^Y^BR5Q<ow{D;R6W^Of0XPirVb?C?U>S28i&'
    'HZIv(`!U)1bt(m$-nMDNv_g0}Vq~VI-uZ?C#LjzIQ(Z_+Y6EL1LhR>KCi)J87_I!sFuX0l{AhYYH})$g+Po$_$hb|v{HTxIZt+0e'
    'BD5&fW`mI>@TuX!<U+N1?*=iFe%1t6PWrKz^*7U~J910A4Mj<<-PR@Be#}^d*DUddB1Ch2NNX1*?gwm#X!{7&%09#kox5b4;;b=;'
    '?TogMP;H2Zv_LIgG-+J2wIE*L<U7%2N#&BQ?cpWlev(zPsU0%4Jf2ci_0DFmp#bspv!C)+r8cw5C0jrFDK^rDxs_=|T2a#R5UAtZ'
    'GaqMNxJJ^R=F)^|`-Gs>2WX>0&#4IlG|Mj|JDyLCLyU*f$hV#Ur9Q)$4KA1Y?M>40;5DbrPbi#YE{Cr8&U3oW%Qg*_bJPWTqL#uh'
    'WfQ#F<PPD7vccdrv6>0LeEeySn3u_16Ob*y*!~b7?c8qD+7WILgqF)CSGkhnz=@bc!UkT%W$Lk2n0B9RYDc({uJ(^r2GQj9pASi2'
    'j^)SpIojGR^Tzcd>NnA>^Uyj~jdAMuk*t9@c^zZBEQLGf1}ZOSlsK?-Lb3)pXk7dYlFIFI#-#>bEh{@Yu?8KoG}|srai2PhB6q_)'
    'SYv1Nur@%XjSi%rb7XL6!HxNJ>7=s$F*j*8uhZ%Jp|zK91WwdS2K4_RymG;hx#>_1XBTF<;LSu$5D_WDqlL+NUMJu3K$~~S3p=%%'
    'a-t81l@n9C_(bi8oKR_>X%3-w0z8xk+xm$$Y%%|2?i&}%#c8ezDRQ#EhuS+Wq?SjJvaHt<Q^kMxY33jskB8I$K=ZF^|FCXspso)l'
    '{-~?yMAgh4-Y54^sse*gE)AR>6`$D0=S>>V+Ubp{G!WlQ+XVN6b7>z}=2OQL`_M~|vQ*2$@9s9O=aR0^lg>H8i{O(}tAzb-R{a-V'
    'L}~sLRp|CgBEc4yNnKNgeSwHM@ibN1Gkq}EOFp%4D8Y<|96nF2wCugf4j%tzHBa57H2CaACm69Q*nDzoFHZ!vg#LoO==zA|bbV?s'
    '1C7b9joD&h+44YlPss7&v|g0s+2mom#;sz<3$!k7)eiOL<DV8)N|)urNp#|I?W)G8FEQlLT^$9xA&5g6y%W_M`1m(>kAEx{IBtiU'
    '(HD1lQu~07LR(ECu<PvckFr<!{ChyxS)R;!4F(`p`kz>f)QiVI-fiZOe_XYcDCCI*=E<s+ok04njR|85P$Y2QxZsbuemk}A&Z(8~'
    'mFA)GF%z_ircnEWR9M&P;P8HJ<~;$7F|k!Ws%%Ya6}YtGG?PAGfUV}LeoI~9`<~_N4sgjLOj|}Kcf$}bw)KZ=vgZaxKX?c62$%MU'
    'G7EXyczkYS<m(SE%k?!M{Ggvy9))W4Vl#hMEU0N%9p$1l&z@k6lg<Po&K!?8FOv+$7YDOs@bdA;Ek*5iIc95R@N8r!C5n$`u&0-8'
    'AO9(X`MBDj(^~_bSZKD7|0N$BKmPb&3dRwSQM$%B5!fAmLesAKW0xOS3Fdfu{`ikolJriSL}ND+E{@AWes@MWuV<!M=e<ESzKM)u'
    'jA!{457ewvhdZEJ?d8h?CqkRSx8_bwlJ$nxv9gnMJ$}E)agVA0!(r&@W#+jaElMJ{CTm;*IB}lqdHfZuHD-+qz$nrbhH>OP$*#4T'
    '?uJ04me$6vpPc-fvWBt)OTRCZHZ4QJaKv@E>Vvx~Oz~hE7Y5y^EAK?#7hk1?eENq3I#!AuFVGWioAl-O6;vN>8&~+Fi1(X~RyisK'
    't_fIrn^gJXR5V*amavkW?fL~TJC0ECUd5j-s8w{H_5^5*Nb^8B$aIFW!?Z}Ce4aC_-PTumG0#_x3w{vW-;J&GVzPzQq?s+!>%8m_'
    '^MiO8`Ziri4isjYnZ^Zw6lm@$^YyfeWnJNWd})57R)7y@1*Of^0hhAVC;G-6zr36-^6hr;jkT`Y3BUzDHWV5qY$4dH`a*0Z`#Vt!'
    'Vr{GLhS*4`+Dk|AXl1z2^~jba9&#;q=_nXg4RD(sFVQTLOE!T@?dVp<(fb{*qEWzCwYr{S*0`}hneYkmNoBNh^}q?ly2|&IkIVAa'
    '!PB&WTF8b{jIS69fD}vlqXj9KR$QRCh`cX<O0KWV&p#^i0iJn{3>AshbzZD_>}g%)+pmIf3ocaC##R1E`7!hQa$X`24W*c|VkRoO'
    'ry>^(rI?r)HJp9$GS5`EmrE;dqBwmBaFcCPS>mia9wI$0Z@%b0c=h=orEim3kWh#gIa>AS{{w>bK+Qk@V@Wf8Iv~s!@F`qNA1zu_'
    '++cKJlB5)*MUNI-r}+cy;n@U9D^iP|Hk4KeugcktaVf=U@naDP&X+%>wtQbbq;>gvS_huif&A*aD0zZ;@Y<3J(`w+u$b+LL6|C2U'
    'BD4~ym*U`PJ)=NwLn%fp0P7%dq*WD#l5<i7`C9hAubl7A^|fh{iqhhzad}~F(wT87#b}w+5S4VMkEU^zuf>hEj;vGWD?GKY2}Niz'
    '`&!Iz@l@BAVNEMei`u7wjeq;A-wxg;#pnMC&FRYg3Z7}*w0tda+Rl-Fm)|z7^0lOCekaw(pmmM<TE;XzQo`Dy{#TxsEhJqedo%>('
    'Qp5yWv}$Zbf;UUP<aBApY2m8HAmRP6%9qPFtvD@UJb=S5C974MNRxGZi#kayYh3Jr2~CAAr5G)3JxV_~DYG9ihd897w5*}%<tRHi'
    'H8b?FhEj|cGE~Tr^Mj_;kc!fxh6#{!!`m9`C|3&`H(%$;`nt%MiAyO)3!U~A&FbJhO}3AJ*U(i`p_V%&z~pOw&4R88MQDlRX#dwT'
    'gr>ElTrKBN%lX$Z@0qqpMQIU3vEWg0z*i?Or5G(@+z`A^r?3NQTuL!oz#*TA;~j|pSDqGZ7`uwZ+qB}eXv11#`Wq;A$htnoYC%V}'
    'c6P_qaL2EBE%d0KT93<VYC0YwBQ5vHcNMft_uQx|)+X#%Hbi4-T}1Vg0Jf<M)AcD<YbK)R^DHyl##O%7Nknsk2bbyRA3y(?CZAI4'
    'ozK;ySgo6g7FvWW-AA7@HMHWiexk7^@+nQePg|s-w5BL~ZHgaK>Hw<<MQ9yGlWNfV_Bu^|&>_o`iqrbRHst7sgKv#YavTInFPfsz'
    'YQY^eSjnd)2QHT;Zlsk0d3Eq4HFHy?H(w~NK&=Oe|I57e<xdA+{u?F$&aV##A1tj<t%gz5Ky}$-v0S!PSgjJgJveG1kGepu4?K0S'
    'z?&`SM&OiGoYn_~^c7bYg;azBD_W6SCnMGVu)@16mx2)-nwL6xr{-tpW(E6R^(Ja307_5TY~DF)IunPOK*8&n0L<MN=^gd+4Q5a?'
    'y1q4d$cezD6NY#^oO-AFIAxuUZE(72(*pC@#NTn5an9%0Fb=R<BzUd36MzUTg?B2$Zq~Q5>cYFQWV7R)K);%=U@8FOk#(*Li$bb9'
    '0V}NZIGs}~p-T%atbPs;`BrB7eeDQS<yPM5eYu1#)#hNwBS2l=yyL1ww)1l{gCQ?j0Nmu8z7W}2k7#%gaqv<ppB3r6#8)|_7lrmL'
    '|2>D>_r}~o2y2nA7UhnYFV8s0zvlpcwJ@gPwtdYzy!UDXabfP#dqd$r3+V}BEN-Lp;r?ZkWM%Cr*Zw~5AZs}-hXhJ5jNYpiwmi=o'
    'Av4!QB<JAwoEl$c_f3w7*bQMEPEhYT>z*XZ+9{%rm*`m0nB`v@?0au-!L3s43zK;MkY~)Qq~X|DLvM7zrQrmmN^7&`V;!~S0n#68'
    'Szx{LT8inp)YHnzV_z8K*^<U;2$;iF`mqzO6Qr?1jRgT3W~EMBOSC5p@dDrGGORF2ydBF8(Ky<2u}pkvKig)d<0ZQK9!Pg|zPIoD'
    '!%$mBpo&Zz=F?6)_o=Gt<b9*05C>0(McOpF-7v<R*tVx4nMw8E3j&!?v>d6}Jsd}lenuyizOXt*cJj@WO9xY5b#((KI3*bqf9mA6'
    'wz<{~nD}AD1Cno^JZp~sYs+UH|0Gab4JY5SD8DPGX8ZVKW+^K1j64}<J%wOulI6{`p!U(40*0z_1w;KrEAzvY%h!g2$Rw3Y0K;X+'
    '8tS}m&8AI5UQ$nZzO_51YqOc=4go~SWyiN1J%3%M+{X_t^1SPVJfq52e9O`K*JV;X{<P&8Fz7@{!1TKNTh6WLWpd3GzjYz&IOJ>O'
    'Z#k8o$z~gu*OdzqM-_?vmNV&TncU@r<K*$5vc{w4djuG2LR27_7s(1!LQMdnl5pSZy!QCh4=JAvC+b2%l8Vg%fOcry{L;#FMFcSP'
    '$^HGes;9ApB^-QbLjgkzZi1oOeWq^B-L*VG(nchZ5ij@*YpN!KDDZ~1iBN5>Ow<Xb4;u;?-C=&qPX0m4ZJSIH-64a?coK)UAyI8I'
    'v<^3JFp2%x=7k&cG&8H*I0QrlhJk*&uj_7E^rst{^0)cs@%P=3lu@G5&=!~8Qko*&Iz%v;M0)S{t!gQRVIMPPN3k@!$^_b`Z9*Z1'
    '(^IzCnh1wDKG*#7psAFWdQ+Nh-lhc?`6F$%IJkOF+rha*$imIjec`t}B72svcz;s4!nXp?-|~p<S#B03g$f%An9*2UJztJ3(nTpu'
    '(;`D?v=40k^V0Li$Wlgz`@G0fGq_Zp`aOYIT#hE%QT1@L1?mYv3_Z^LR*yU9C7z$IpnM_O?D_>S<0DGpI~CNx%Olgc(&TJw_>O($'
    'DuG$Vxxs?Pr4=_)9BrVij9$bxlw!t;;qJ09pKys+6N-oxF;dmLi`r4{MDt3?<6^}XvvtX5+y9O=CgDibI?A<Q%C+%AO-ET*`M&Za'
    '3bDb!>SeONmb%V*0yIXTF>tktFXfQmP>Koliy%Bu%2+PFXMKzMZTl3fWjLfjoZ11bT;*%|(H>wjL$O##xmtF#ZIdrh=+;rLmYv5X'
    '*EJ2*Rj%+u-<BP>8l}u~H`0Auq&Jz2^zKScjeIcc>*OJI)gt!<LB~zt*;p#El~n(QHyZLdSPe*A<{vrPRWA5355m<N%4tfqwvN8y'
    'ZU8Nf^5|PFoxqG#iKJ>m5J3>xG%2QcTf+8Uoy1OnC(UZa(o;Jfc#5WS-|B*|Qs`>m<S1LvUa5P#-xntFBCq;-%roY}{gjSZ&@#%#'
    'iiVvnbDa;KL#Nx!&Fr3FZy0$ok7U(eiv37CU%4L1QADjir)nI)R%v5>qvQ8vD?3E10N$fC!P+r-+woE_G)4iSCwQ#{iH(}w@yc4!'
    '<Ndv$v3PoIikZ2s*&Q#?K1M&FJvGMSWTfR&tfyG?rZR&vtQy?*Dq6o03-U7z8lMuZk}8YAJ0Th;&^Wm8Uz<g;Y|`xd6|d!vZOPfX'
    '+?Z|Z;M;!1j}$+qwO!+8sO?p>mV2Pqj?<+~;4Z!$pfO^Nfou5fP5zK)vzzkP`IWvvjj6S!PaEzq2Mi#&(e=fn2_EJv)@!(WU)lC4'
    '7U@3Ii$XQ#*H-fGN^y9h^qElcUZqRDt6RN|r-6f0HBE4w-<#F;-Z4Yk4S-$I5G%z~eP#Y3rILiYtF*l`4vxpzEu6lvmZBGVX&ec_'
    'mKXY!1FSAiU)XV~fYPQ$IIiWD9i2yQW2gFZ{&~LHG<Dhb2{z)hiBo-r{yhEo(bNvOyv{teFVSTrNgf*4hk9WgzMSg2{;L!w)*gQ<'
    '99c#NB~FMh3p?()PxaxxjN5A%m91Rm<74$P>}8I&*toJ}_bJy4{?Mx9-c)jOZJ%Jn5H})%#S!`WN`g&Uu{&O%W9-jQ^_lqDeO|E~'
    'Qcw||A~H>MpKR8^9NLG%>XD{~CCu5ptfl!}8e0$waGmP&>C<$M#~jLRd2o0@B@2So(~>#1Io9!m0OGWojy~8dOf8(~dVn0qnvPF7'
    'M!sZj1Q}ai9}>C~EpK1#T;>flbG{dk<McaxO6kr@H&NFIEN=~g#c}SsPR1bxHRcZQR3C&tE2Qn}Sz#?Axf|pMvZKYW_f%gvKh29K'
    'lP!-=TXNdcutj>BWMxt#U5_Bg{z$(qq>O7hU8Ic*erW5OkH#~Z84KeOKHlk$Y_8CimY>Yv=sI6lKd}?w;|Zy!^@(Zv<+CgM&&NJ;'
    'Y;%KOyH4wpb!i{Ak3wy!m_}qNur;-#T+I<CrNfz78(5mH2}Nl6)7(STxE)eawvPdomGinwwLFT{^2RjsCY{UgRNS^tvD!u>mGDef'
    'o0{G6V$7&g#&r@NRo|y|CR#ql+LWdBzgVW*2I_hgspX7|rB~1pP%&E`McOfmOU(^;GIclZ_!Y111=mZmkoxF!(2iHp6D?u%?Bp5}'
    'P}YH*I@KVZs=|u5`MmxDmsXsX5l(^6HqLnD(2CRY!MQTjmR;9*Y5NpwTcVWZcX?ALF0D9}&k;8r(qUx*_B_EI$eK3hc0&T_W5X38'
    ';!sW5?{mCy8@!QyN+<3fh9)u6BmzA?f~X_}VoeLVpMx}bM20kYpT9M8v$}1g`a=<yf;Fc{cBQ?M-BTyxP7q^pa6GE^7)CbhooKsZ'
    'j5pGFYW{Inqz|2FJ3)*!(K5nx%#*ej0>^FLDDe<y(x+;y=uMjCTU?j9px!{locLOpLu)9+%-Wc~Fo`$uaQJYl#*JQVw#n-8_bm*='
    '(%ooWY8+KYsGxZ=X*aa~&;ZKOM>ea03ghE}W#^0b1T!{{aZlA!67H)W@^;MKAjG0IhEr=lDL2zLVmAbFMq~ZP#zwOwo?c%k(jT7X'
    'M&<u{g99A#RV_5G*3CPxJ;53qWpu3PIBIE{MtNsDUVj`0Ji|KG=QbabL>V<9h>)kBr}~uV-L^=ki>*TlBI3I(q=B83O#JE1W|OSi'
    'G)(^ReeLP7YeT!rO2;ec3H5cJ>MJK@Kc&UO?T#1d2^WC+;t49})&4_8_!K`LDT24Ac?J!GS&I}@<cIcG`8swrt8BHqG;kw`>;NZi'
    '=_L$|Da#>&igC7bs*jzX7t%a%TwD`^7>xogT`Wjn;@!MWry*5sCUSMguX~wh+1eCKmm0@IUM>s7=RL+|`!Qe5Tq?k08E%Kp*s!jO'
    '9M{s;5pEE3O?k#f3-y_rbVCUyq~sVd82|IR(JVGpfGrmX=Q9rQkN->c`)5r?Lc6OxQ-x<6s2tG$;Q3tOoK<!RXLSRa)jttZy(Tbt'
    '-0=8ci)4_`2N&`sd?<$dhE{+?iKs^gQ9@b(UnT`C@HG@Ji$)`h;d)TEEejf(sj0xjqxGSdGbEpi$Nwrr&C1XgU0#u%7mxhd*V4qy'
    'emI}uHr+a&k7JyPRu?76vJ9UFm8TAAVOmfWTavoeB4{XrMm$$Jf5NrKW|7tocKQ*o6NSsEa<)kDV74YKA|`?d;PW*OGTaA0-4GjR'
    '!Z^G&&1Pl^gls~Q=uUvfh%}ezpym1+>Udm}q}>o3$73A67b`NeauVGMurYkbfCyJPD~nsRS;&rH-N5z)+t_H{Dt`T)k$&nZx9s{+'
    '^0d-)suJGs%yphP{H~vPh<Ki=#QiCBlR5mZU-33SyztLDHkrBsjKT3l<>`-Z%1;iv<5jdzH2T_$Pp(SZwokE<Vq;pBOy~JJpSf0~'
    'dIL4)SYu-IS8^#)^SgfHLoFp0uXfAu>28UJ`n?p|HrOjT=#F3U_KTsNJWH>oQXRx@h{myBPCa7D)?}?HodAuY?P939?Ig`sj81^Y'
    'm}m@Ijrf$i__mj5_KOcsUiq-kxPsEIZQk6I_XPPeh0yM<#CjR%di9gpmIvS9eN|Sby+MdYYuflN530%2rE$(7yMCYR(17@>!%K?r'
    'ty`tD6ChDM8tp~KCc2-=FnTmcZ=C?fz$GzaR7)ghfn%p%FZQV~OHeOpBbzUh&R2<=%WHdyhI}5<tQH*3(xgsP_DwdgdhEBl&WpU9'
    'FFGDUjsskd0Ex#l=F>7!Sxe`Hd^gPZCPR-q+z)&s|0>-`nviE}C}76iyM3T0Au1RyWTA84rUmDZe9bM?1RR#rrG7_4LAxfUk5Bdb'
    '<k`Y(7iQg@qV5EQ!$4+Vt>Txwj9YD-cGmHZMo=(mOAH6$vMbALN4XPiUV)k#t(LMbO&osnOy4{o&IWkVldi1Ig0?sGJc>%6oml%V'
    'Qo>MWx~Sg2?1nJPNTXP#{pDtB+QxzVLm73fQEU6A*68N0P2^q<lZZ8miGI$)EYhO-w%SABM1i=fFE>-OZCtQ1bb>u*Fec)4`^Wl2'
    'Lwn<Xrq8{fFY=F6E@NG?eX^-K5cU=dlR`|}rN=Tf@de45zNJ?Ip1x1s&xwPHo)DkuyLzXx?3<_E5RD_P_*@n0LwX0d>CSSZCny*X'
    'hkTTHerRnaWoGal?=~G$P##s~o~tE*a~X`*k3U*M0Rc07uC@h^^UZ)yINjgs4V0K6k08(0n89lbu(<b%yCD)MW)YvO^@QiL1$_J|'
    'Q-UUcr4l$~pQ~ktXZebfI^yQa_MuOXZ0w@*=?V`+;U>za_VM$|^m<yP-<PtpcTKM|EN$h=^TR4v+$T?^sAV}kxRMdkT}|#|ND9Fu'
    'vQ;Q4yuiy`)3{KdHp0Egxmqqboj?BZIyrb+&L#UYPOMeq#_2pyY;e+qYUEfW2X!3|&S3i2$%IzvPB2VVLwf<^pI-6wFdtmqJpNyp'
    '#cOY(K2N5dc!G1ibJeK(Zffogo_^JY?7BVbggCEM^~zUn8W()d0_Unm7-wmCD*E{Q_PI|Lo_3FeAXpb^bUfln`Kru1!VPGn>Rh#H'
    'AIolOn>ViTBOk-jxoWsR#@+aR!Z)fe4IHKX&sEFyu^AkvQdwIlZf<#q#3{<T>Y{#KKK_`Monw>NrP&FSh@;Tca!_j@H-=T(Ik)Kx'
    'mAI23q~p$C*kzcsyhY=JPXVEGdzH2}4>_%dHWV>cJ@Mpqnwi=OV5!a5Ur@n1D237g0knjVZ6WiO4P~UP6Ts$apudg1_(?7$x^tq~'
    '7br2q(NKR=jr7hSzm64azS;2#8b$|+K0Z0*frvYpbi4u|ab<a~`q0TP>`dPBDAHFXOyHFnp2Jy(ccZrbp)Vhy5AvUI;>foZI?+m>'
    'n!990S&g<&u#<3PD-cp(<wK`=?1o4TkHY8YdguGhtX5DwQ@KbH3SY^`70bPumeWP<Qi72oU)w)-35B%x6nftp3YfqaEEf#7W%2m?'
    'wVAeZgV3}ah^RE4e*Ut$I+l9g$f#H^v3i0a3`PSMh=rC|nsqKq^;gm%QyF+_;9iET+lHg+cWJLT`DBWjbAjFs2r;j59DB(g^7tQd'
    'BrChS_xzBfmQTTvf>E-vQi3pU^Ma!rpfS)EUa={2!FQT`8ayr1tx3Bk==ZSvVI1(XR#F-MLi_a^XQIFC#Ce_0xzOMA#O~uU9rl-3'
    'Rzk|kH}`?R%9NBwG|7P+@r9Wz(aNl4>b@HyamIf2<-Arcp-Jd2U9FO?Pq1j!iVdOJ!kv5DKE=kG7cTHW4UP(XAl&i*Ny}7%^r=*L'
    'E2D$d@iTLq(xB9C2;xvN;Q1?SGrqvJlq2EQ4e+5;d}Q;ZJJ)j45(#VjDea8IzVlc1eh8L?TM;?|h%vF>L0PYI_0g5}YJ2fMViYJE'
    'L;DNaEIaIuSI|(jplHu(NV!aI)1@1yFAy<fTfdk!3F_|zUtuwo$bQ>Iq5E3l*La$aeg{Y61<uyntHO4G#E{*x{pEn_o3n(QU8gE~'
    '!h8=>7510BMy%iYshtp?FBfb}q(Yokdl}vG$`s^{B5hGvUcE^_LGyA0*a=_^91onoW~)6cw|SQ1xt87O4y4d!XSGV#gOgNxYKGb7'
    'm!TlePE8$1+kME<Kzf28-Q=^BUh8upnP`d}b5lbpW<-qMdCj4SX~1`P_q%?@k2NQh;hIi2%Z({`JJR+kHdbt)muFCqP`S#tUj@nf'
    'yqIAuDomRO4ywVKN50_Br&zjFuJS$o&Y{{#x;DiFAAC5p;sQ;_8PngVxX#`51Za#<V+2jBIxZjF*Cf`fXf1E9EG)ZDZYMxv*wT-i'
    '-c<v30yKt}e<j148;&Q5EUY#Zk?jrCn6@@>*JSRDBVpF^DOPJnRb5Q;=Fv>sN35r{bNcLJcR+8>efBXl2~?o!dB*&|mTH@|NZGUM'
    '?G#Y@_+hrF9pQ#C3q~~&%NqLzCg~~{J6_!szg2PX#l7r32IpqE*p}IH0oj?pFo_pa^D5$vamKcqr`rQsNZL?Hd^ben#2QDnlEAo?'
    'GFu)G#;(`^R6+9LgP9H9%I1T{z}h}&Y^1E#`7!Nw9hcXtX~Md36jMM9Y@9J9n+-n3UJ-V@1lzQzyYB%)6b?bam;mT*y)3V%rnog*'
    '+URQg2#po$(cTiw0VOU)$V4GhIbZ(QPwD61Zu4dFaKBjsfY;fs9}#d}iwF@8k&AU|U>&jKQ~a)<a8Ex63)lP;WXn=neuCTa1~L)Q'
    'S_RO^&A)s6r`eZ(9=y-fyBs$?P_KHN&mP(#8ZFRhBbIx)d1zeahsvkHq<odMljsT3SXyl`%XglyVJs;%EmBchUr>Zwe@o}1Y=u!u'
    'BQaa2!n=OO+ghuZ*3K_>{fgHrgsp+M<&F8YS>^|V$qTKtzA(h20gLmKC(t=iX&ZnFh@wckKD=X?;AGaqIc>>KXO(9M#|CysW=U_5'
    'M#T4AJQ?Z%@J*R*xmmBNFdF$Zct%j54{D$hrE&qFoeKgY%YZm+izE#9_Job?!<@m>GSSn4mQTSW3&!DXdYxw}&QThQAg=Clzk}>Q'
    '{y`4{4l{Lu;4>{E0&X>@65k;R!Ram`$bC`d_j%(I5ZioXL-iC&d8Ht!jicoObUdyyMB~hbGzHn*vLxF+1y2-AMSe0{t$C(M3WGc_'
    'abU~d59~{ai~J^Uk$_Dm6^vFAQJRe_fPnHQ1aJetF7IoH?2#=dU#~tM|LM+Tnnspe5;$*UvmEd}Mv<?mji;di@*$!~5c9k>kAKLO'
    '$a0IARLL;A_quMP1GY}2U~^57UYpt>JGK=D>B?uRp{C=?1%PIu0l*sWSvuqLNF8O{Mj!I1)<Bt_b-<3RW*TyZCH?vF_qnA~i<$Vg'
    'I77aaEAj_y!)ihxc(`XF$Yr@oC?H!CgjB5s0^rZ{!p!o<1;7hz8WG<_-<SfNngE2>9ta7oBCDBk2tp>dds4a+$Amlz!t+5Af{BKc'
    'Dl21h?s*Dd6M%R_+s2}a<z(8oU7EnE07v>@@jf%xxl0k`+e(Duj#p)2A%z350|2yeyq1N~3bHIU5mIv2RwQ(4yoQ3Cd6^Vg;I=%3'
    '#`gP0JRn<}Dc1Wn0Z3StBy6%BZOnB-y*d>ENK~bQ@%)XsFY!pMase2{w!*O7fS{%sJb(PXd8j=pXdtPai^wsL__!{wTmq^BqJ>wf'
    '@=fi4O-<%t$23}8B%9hH+pE|-MBd;;TQah#J!zfL$bM5CDN`mE=_;F!htTTtW8TO-{{DeWh4ewcenho{<WHzes?@4#D1f}7t=EaC'
    'x8qy9u_cjOL^UZ*RAE%gDyj)Wsv%%PrO2hWtC|4BuLh9`Pjv6i{P9nC%|WtEk_QX(Y^$EooCaUH<+fLh_-gtbavz?aq1>e#hX5q7'
    'UDU(mc#07h8K?<D?BMM2nI$gXZ#aWFBw(SPMbXc2dNkD^X()oCkp=Pm8=b*yTneC3Wb=e+@jQ9_gG~KILD;`R#S@Fd<xQ@4HR^y('
    'I|O9Ix{B=BIXQu_bJLi*#fXUbHvYQM*?!aY5nPoM^~ONRnTk~sm20kOAo*wyNZ-?^u+ncTe#a~DST{I;Q^69Zp^ZZj5>_dyV%Wi}'
    'q*(JUcI7epNwGJq5*sV?O=&WhBFMH+SS;1Y;V{emkas+UM%qrjz*FvJaxELwwEl7Huah3zA`JpnSqtSn7=XGyfPFiJKxBA(l|z9C'
    ')*%fAP-v$iJV7K2PpDl=LH3I<qh1x|4Z155$#=YjN48sFetowsIbT&S0d_X=LK+>IR~d3hz#`waK+Lq{X_g$4u&U``CVh`KwYoMg'
    '1yD8edYDVUGuP!5kNax^kck};pkhckCDw@6A=|TsK-D=Z?&CHNK?u}%oL@e9^}#+?z1$YqlDM=Vd(>bquy0=2UBOe6EnB1?M^tol'
    't~wAelkMX_Ut{GUR7t}3t$m~OtLpH2D?|8C>xzU1Kmi4Ms(fW__!bcHo)<}*7F<ZfZs%5IB*b2_#udK4AUIbIl*dWRO=9Je&yAW@'
    'ok<-S`d@f)5NO&sig^4FchtP_LLIQR4PM#XMhLLykTa$V<gQ=v6RIINzp@5#Z%p;y_azsxrln5?W(ieK)`TBT0`0@9@$r4SNy^&s'
    '$AM3a^yjKHQd$sRAELM&5~$FA5aoWM8gwwr2R5sHA&4{PWT6T&QTTc72sfI9wk~x|RLo4{3STz+8e3H_r23qyCj4<I3ni@}t5$a|'
    'tMq>~6**N9?Di@sw4B-@H_%M*>h?~GEN@)!M_e_i8qC9ooU4h-4MIrZqG-S2N1V>h_LlGT8_J9DhR0WoYU9|*WVv!FU`EjEAsB0j'
    'z`**SO97*c_;2_nvg*qh`86!pJEWpUilT(yI$5Q#LETWmsMx?a`qk1*(%O+JcRUL9n^X>QZlIZ<a>-{u{YK3z$R`xF11{BDfjg!S'
    'iDa4NOP2y>QhjaAvMLM}@ir7OBU@^e!k8`+TApesVybVQXl&uh-gDmZgm{s`=KGDFd<%27Hl<4u6Y6*I#n3#F@dWz$A)nax5zCvR'
    'Z&ZQuJpII5DC>exNqX=jEHYM7_N7Ar;d3ZcT??4^&ShDd?}%OOh6d6Thg@f<hKzG*i|Gu?JO;1TFv@NS;)MJ<)%|d8D5X?jomtVT'
    '!Xj=&Rn^Die@c?IOc#&;+<r5qq2*4tMq`^TT!*EbG|xJ3YkC6_b6kCpM=Qj)kN<3xfc6vsCce!*^>>@JfM^s61;kWsasHiE<We2{'
    'x9{=$gAqHnzprDBtoUxHsTF5Z52X<R3^X5VC0vi<Tffm024mgScYyrsX#yUF-#`9yLzfDp0`hZJKl04T9D0lIRLWS$#6qYg2vzsc'
    'sUI7<Q$G``;5b*+A%|<q*t7)+dcqJdtUj7@a?p!`b^7Cv?Z`F5>?XhirSEhUt#FdZ`yH>MwP(;4^hP#-Ed7SUo7-q?Q>0Do@1c^a'
    '^LkA~yD!+{(U_vyzdp3~W}rNIJ20EY;Bp}w`&EBf5KqF9jTTZg@GX_9)C2*M0`P!oy&lMd8&MsSps|AZn0O^Wb&sDa1{dc3-X87m'
    '1~TGABYG_iL{dL3Ahg*V7})#xUmsQimEV}93Vb#sLHco?N~JzGGHzroQby2W6xyU%1P4+$Fqnm%e%mJ-r16**U@u-gxp)D?qGiUa'
    's|i>k@F78SamM?$_gL&eD|AiBUXxEs1b{X8`^UduN%-JdUQ&|!y=i#`&4~x-nASm8W$J)iUc81vM*|ppfU=cT$BP}NXY&Dt4e2`l'
    '*WWf^@opTf9vcB0>6@k;Td4-V6CzQna=;s%%Tj)u=Itv&0JJs(08j0&)3T1;_KikkYP<rJXXM)w2OCKP-wBZ@G((6e*pPkx>y^22'
    '@UBmGz&_5GfQ7i9G@cwetO==9$|wr}8^N>H*8UrfJsN-q15<ut*8lpqb-M6wn_q#n$xyMBE-n(Myy4xrSW2D)3qj>%kx1YD*S~G5'
    '+6HZ%${z<KPg{x~sSb^`B>Lrd4ZR_XI`4pjIv?||zipB@G8;F&C?0AFV!%2wt6W;h-x>#vkgaLOu;oZ0f-*~HIi7u2fZY&@GO>-&'
    'R~<O>g`4C~z-T-QY_2fnyvmEF9$Ov(#uLp9RfMKxF?X6&*Ut;kP}7aE&086_xZ!V=^>}1^C6+nQ^VLoDe>9%(EEg=OD0uw)^>u#N'
    'D!Au{L9MTvP~a4icocnSHd({&`f<)-n}<gc<qS8b?oZgDZ7U8}o)`MC@Y$+t%BtlV#h!2bx@RBy{_AfKE)zUPZMrvtH#?!yk!WB5'
    'g^mMx>2;s~x@fgA2ptryb`}RiJ802Za{2K2ubX-iuPI$D&WebIjrwxBz(MG?MG7dgRf#F<DSkh{Yf_Y7cf5k8YTOHb4f(YA{MXnZ'
    'I%wA`Xj+a0nlfYC{9k_yEweQqiUZvM?1=-dE4A{AhdWYL2dAI^dLv&tYoe016^_{$CtOk(*$G4C4P;_=BDp?+@^1aYzSA_*R#}>9'
    't1P2Ql`L<}XoAE#qj==m2F^tlY%Nw1TOI-Wku5&1qOP05YIy|6Gj%i#8XNhT-_=eGTRO=1<&*bkGOgt|cez@BaL92S@|0FUmoJ(X'
    '>19$}r)JkbmhXd*(#5+cam?q3`DSJAR)e$a6<@{dhJ>S7$BcKpCVnrQzbtuJ)cl<QSzb_WA0psjD__C(wu5i`1s>wS7Vwblc|J#J'
    'IuSY{5`}8p5d}wZt9xA2ZI&%ElrhJ%*?>W~nGE(@S+NW*l3NHsO#8zm+6d<_5)D@qSI{|A{cg(>#zX2C1aQQKMDtB8j{u{g7T}oj'
    '-dj^(9CCiNFD%5lk&Q+Zk{BPGUub&;OjYLq4`~|quE=k5S+EvV&EN5(L)a?9h0x_Xm+kImStqv>5KcUvFe1WOH8^gapYQs^NzCUW'
    'fb-0GjrpxXx4hwG!VNaS@}U>^vj53yZpRx9hq!<v*rT=cE&593MnhTaY0H3G`18%u$yM7Y!(m{HY(k?H#TuoPwn!Lz!(EGjBC43o'
    '9-54|eFBYaql9vpv*KQgJGacXPgcwEP>Uy`Ww<1RN`X45oq))ThE)VUfx4SZuWLHQPC(>M0^inGT<JDA+ia3;YX0r7{`28VWi(ph'
    '2UTbUy^mVPP`!1UWXX2ZxRLLVZ~`uDoJh+eO_sRmaSavuA*J8|;ZuaoH2>7N!j31FJ+6Z5ym!3Np5SY_;=%ff?CbNpcAxDFi(~}0'
    '9}()xFTFo_v2tVW20>+6^=ScZWy=>gy`bxl0=>rtoYL=5`XB?<W(jRCiu%?5@CceqY+I&5<|k?)Yoq!ly8ejjM)cS4D!(k8th9X*'
    '45@3GQKh=f?pZ#QJ*Kwmu0INWDzyWg_IYK_&DTxS-U*08wLgvsP%W0P)9QZ|MzI~v16o!uoIcm~MWHM+^!sVQN0urpw7;5&q!R5A'
    'h}{7cI?96PKDo;eo-LAMnQYp1{<8o{aDu}hB*?SZRXKM)v+a!{HKq+P^{1`Y_si}N?uJP;+Gx9YXBDKaQd|A*5AB3SQVD^!CG0HT'
    'LI_o+_#9$_OSIJX?|zLdNsUJKD{;hjN0adNFLnLWQv5(`AG?R6Yz{N?ooTT@lqyT?NI|7`4~y)6usb~M36G*lY=>a(7>q2lDCO8t'
    'k?i^=+UPxMTrTf$RMTW(H$<WY6Z<`UZJ12u*NscT<gJ}1xMVKwjXT?Q{gJHS$C?Q)o|9GkJ9YwKgwFO4uAe1?OWcKYruco~5}o4p'
    'hz?mXJaU1}(mMU!kO*g@_7_LBjnibsA!pYwt4<z(15VMm`+3r;+1(J?#`?atYY0`m#{twjZPr6O0Wq%d?81&Vr`NJKKB#7qj#p;H'
    '5f9z4f`KNP`*NK$pV#pUI;K%1pmCvYbBWjYSNAxb*bPCP*w!L#eCKPYirYR9^OJ8EcODJa7qb=CmCYh%H^>VoLuxWacff-fH_5Yh'
    '`m)Hh6HP>`9(VaBy-wXRyf2J)oI^Vq4ms-2okq~{%A&#JDKM5eUN!9B8>Hw?1a64L@rQO!qncc4HrxAy6X_2en%iDM2V+~NRKUA1'
    'OVb^cd%_TpZxt~_LEB{caBVglhX8^yK4_tOkj#rKb%d+JDHm#qMtZg^{I63kK3X0@#<UBKbV8ee{Z^OuB0PiF6h{<3ST0QM_$Wx*'
    'IwAgbUZm^1xKCWlhw^scmc@|YErYb~MO<2n*N<a6t3jbku`Jz1Mb{5&<e^<3L$K&g@+p<^&Upt?A@_4|FFLXdehR6|zNZ;XT#q2f'
    'V>{>S$%BlAol(Cp%pc+~)ULckTW~VVIg9>IfbaPpB_Pn2`DSsBH&o3su;UlJEP%AnPdG!aWv<^YO^fvLQo3pxG`>(Sb8;HWhtYUD'
    'vqQ$}gH+D_(#Y7D-VgqVt3n$0HFS`y{ztoA`dPquJf1+@FT41revs9E9=IC<@kR;`T<Epu+jP!%+?A{RSowkTUZ<naxG&X-#tMJg'
    '(?!O?Y5#>@Vb-q-dmb8gW63vP9&+7qWv<JmqhQ7Lc|(s?2PhS1-W0}B@6q;p!+__!mwNYbl1!(KlH|6JN^3%eLXMDI#fsVXdBccL'
    'i!Sxv<F)x!x^lFpxIRw?7i{`2RcpYn4mW9|)4A>QhI;vXd03k*|G9dHU6iWWsMz@4%ocTm9j|~xPr+D79Ky=sW|OXKz;1{{ncxcV'
    'Qgu0;;6&Ulzn0e<PJCYr(AO)YH|EnvC-t`98|n=c^6pxyekvO<C}iF-veRWq0#Q|7l^T_WS-3yg4uDDnY$q<CvMzqnOI&Gf5u|w}'
    '4&MlxmBG2P`&hFZ;={lgCS=4JS7NWOI{$6}?c0oOj1jM=XJ$1uS?dj9e<<R{kVU~)4S(rtL@9eLYw>&NZV8@bJAj=4-y6rg>O%}('
    'e=gI)9K2gWMXg&Hy}^i0`!mQRm(e+-h+3K44I2B<)ug|PZg!DmS+ZIUU_(w;$*Vkbf8*<1O)Jo}AO(|WDQ(2o#Key#5Pr@spIKE3'
    'OQZI^8%p{bWa0>^4Od!wdo2%uu?1QYropR~ff_%T7MPED4lo=W<taojj-^YL$&MFbU(@tdF?qT%Drwq~1ceIXVF`@TuaXi%8Z8fi'
    '_EXdplJK6EKWy2rT@Qi2=5a*58MURtLp*<xTB}2oR-nWThBhYUp$E?)N6s2LlFD-4{(p^!WIS7zwLQVZY?BO543t#v1Rw$%+cU=i'
    'A^GRBMCEI>zA#3!C4&2`m6@U{E0^q%viV?RGv(8tngC#80YmQN250N*B59EV3T^$^-QVC4&+BS}08NFvJt&*U^H)B7bUg&d3glaw'
    'G#RiBq6)I4F9cBn8)akx$1<@MNykIrM1j;zF6DFq^94!A17K)BC$PL1+dQp-m4`s>T&n9tcu&EC2vyrhsQqzInFpr);ow{r;X7V{'
    'Bdu$iWlkWFzn1P#8UB_p3{^H)pjc90<kLkmcxF-xEVq4xY8G&qbXeliXybzI*#_pt;}IV-ot0a+)poo!PMeoM9P%x~(MlSi%xSpg'
    'LkAul^@r6ln&|Pc4|=pGu#S^mKDV|X?W|hq8}Imov7V<1oSUkJDYkjJb}7hK;bcJ|kZ-t1W`oPbID`~8ZI=NM+XcWwS_zTVG-0vA'
    'CS?8E{D1%TKYjjpMf%ZtXNEM9nkk%GezQoWZJ)A%xinxlV<D}FmKDb#2?`Z7Zl?a{ruYbP#jc-l&E&|p^2cv+RQ%CoJ6?iqJ}1tC'
    'w@Pd$01-x7IkdH0@tY)jf*8ruNZiA0HdF{!69i~E;9x*)9_ZJ*G+|m2k-HG9GPe`J2wJaEt^2siSJzMYSm80vxM!wlT(Y&WM#E;2'
    'Tm4wqud37{#XH&;Dt_0mc;r^KMM>_8>wLRSvNk;$hBPL1sXDRVKmNmJD}#a6XKND2C;Q(}SL&)Ai&!d%D;&5RfEc=zQ9VsIM)lhk'
    'UwMJ%8TzGa*AjHGu2Zf^pyIL3F>WqzZ?)QMLJ%V#x4uB|QXro$7x`-4BK^@gpz`=j)%A4w_{SNaaa0;B6W1%~5lsPIs&cN!zd_FD'
    'kAJlKe$QUepC{W2A4l=X;v?XT<Qg*4XD=)vh!GW#T&k+3w?&@i*9mSZ9MXrjtVq9>M)@G+fJ^I|0Ag%^X*kjIbhNL^^~XcskF?e>'
    'wZ3`$W43(!<82B_-#2-ZE%QV@KvF>XQk68ldHjd9{hT)@sYpQuy3SDDU$2eT4PFyIRN>*&@=}#Ky~=IWnxLu3q1F%;dO!Zd-72}x'
    '@x`x9Qqw-w*LjNLkd`c=6Wpa}QZmx-=aZY|<Nr>B(@T@tr_dCE0Xw!$urPyHQgy~@wg{5iGtEQo0I!!WRr|%^W}0LhD^^*P$Xm#w'
    'P)!wA1vLx|W@hlL%y8(n8zKo0c@2E2x<7RN{5n}Bnd$mQlVCXHryV^x#Xhvm(rJ2YR_T^XQosC*tVX80;U6?O@bIK1VDuN`KG-}j'
    'ZjwQME$gMb^cMh-;skFakYZ1U-WQ83r7gsLi~t&9J<Zeeo)oT%FMm!y|E7=ekm@(dM`@8fhlW1sP1#N25J1GS=J9#Zm(X>7x4KEb'
    '#z7i1&5AVq9;A#QSUc|vhs7-l&?CN-{JY{B8Uee7f@;Rk{S2F_jWsvV`kKMtNk^Azx-HVdn`HInN31Topvx9!LorqlL(4?d4SS-j'
    '@;gW{Br>UGH|aF_MG&UyYpTcb{wQXka!FJ3%P>qg(3bPe-&bfF^9IlRX6OUI45evnn|Uf@=$F4+<{xj2Y-`bGFI^9yV~CXj+S92n'
    'lP`ZZS>HD$4-7{FlTd5(>8KBPm-QD)#n2RN36Hs=*xr<dL%=e@kh>&7c)Lkmq}TnwQ8SRjXso|+h((l{p>L4q(t`7cJi-xNPfro-'
    'N=K0AMei8113-$D2#^%t?(IA0+w$h?JfuVOoRZF@r*)r0+~uaPrWy{?7>)Jo-b{LsvXamC21{%`6PDO<Pg6N7*7=t|_lG}dbiO;n'
    'kMAuATyYIfWCF{72}078MWoGA_>~x#4Yl9>0tiy2eoCY|+!y5p;uU6anag_5{6Y{?ri`MbJnpH0lUz1aePemeKnm1SgA{tEgA-Y?'
    '^-fteLsE#UDeKMNfd`T>*Lc|QGi;<5*(ns4JjeMQhNvAv5F<a<&U=KTr<-yM#StzA40Tum(=#O;r`z<#><>qLJ&=+3J*9Fi>yKi)'
    'KOFIO6>~(Pt{t5D^5Zh^3*RiY8A3o?qwj5oZwpOiAGb<sOqIMy%HIz*+0D-|ky0?$wifMe#c%W5r1%*oQW{4(Y`pF%owxbt-z0Z^'
    '&Gv0RRR)rngf@wuS>ml(XX$c(xWtbGJ9xbA8U5ZQn<VR<(i;xa7}=u5O?el2^pLO2-e8G68QO_5=vfCGt<vJ_tAJeu()0oyzJi`o'
    'Ihqx{&Atj}{E@c1pr=$`7qaW_E!T#FH29<pY4pr^uZnzA-u5mq9TrlFe63%<XJC_|HIp@m%#QQCZ;tBn1AjR5Y_9yC0RfXM1%SWG'
    'f+Zr~Hr!V|4flDzmetKF>E%3-fh5Lu`RDZ{@%eu)G8x10qM^%rR&xSe*aw;quV;9AmK4kW1x&+18Z;?)sV3$6d+f7hwSNU}nM^6x'
    'RyXWv$xjPe^Y!*6;XG(p@`r(LWYu0-7kGFhOR6tFe*R6`SJ~ulrm3yykb+HUeo<dTy+yA7?XUjxTbTm;QnQGIiXZraJz_ZG4a-i|'
    'rg!G^Z%jX9S|^|%2N{|3^loWtN4a*Y>6<EY8Rd;MpjB^fkMoVg)x@-!k4AeEOJxPO&6oXY)l5xF8*1EBt7n^Z)!)V%4$~Ovmp|`G'
    'L$+|~GU03}BmP(T8*L;=O<VmluWz3x8xgzi-q{>9EKSA^P(1~HH17}7cv>LCNq=L`?|OgTVKJ4lZRtJj^C>jn^p~r{(p2oxMNd(@'
    '7y8cZ57+p*$_gia^Xxjw_6BQgU4gyn`G%9UNHX>?9PZpC{e?o*K^w!AtD$7vSCBKaFI3}dnS^2A)Q=l-oYlzkBK<0VnpVkaGkNLv'
    '9WJFs-<c3YHL@LC!#%@rzCWDt?W+7`UsL~=WR*O~eA}0UhNa19k@(}@Su(*i`QB`#y3X^}4bKF>0z0TdnzlBfS7G0bcP-7;Xu6C1'
    'u0BlI13c)!G=00e>RaLE*Rp4reTAVZXfqv-`ufvdUw&*bVtYf|6vIB)BF%30hiiP>(R=3Tr>kVPFI3}dy~RCk@6;?;`QBiSZ8sl1'
    'zs&VKW{p==AM-P8O-<|hZBJ)EFOu2p4qLbV98JS^2fx4B<CG&awykZJ(7p2uVNBiAntIyTQ~xf>KL4gH`i_jUX<6mZE<axMl-T=x'
    '*1LYG!Zp6mOk=NauRMct)vqu#1+DS1-v`X*$(JAZFg8^JTIskPk`)0DGi6VFjUJo!25Bs<-0`^Ym_Qc4y;Cze^|#x#XfWKf5>MH!'
    'e}<_kX&D^#OiIUPZ%&TOCL8+wZ{xmmw7ZNg2byJM5!BbdS{SEo*@<!-_7y*tw!OzA5A}@Z*<Ewo*EGtl*%zvDb;a?bX8?O&J|z81'
    'g@(g4?2PJ-`u7{=XUgT7196Ha)($i3X|8Buee+utuJP@W{kX5oN?x|6Z+yMf1w)mFR?V}~o@4)QmSajkH+?hZWf!1HYGvU~+i|(H'
    '%eID6jLs^PN$-Je(%VkKs9S1mH`zT2;O)%k-(=14VIN@X@R^`pEcnCz2{yUSd$-&!Pt(!<_tfhfE!VwQPYACjOuHa>8ukyv+nc1w'
    'lAGR<xaMg>S_@C({&oKJrte_+vSMfw_UdNRm&7(N`tEBq7}0$@_n-F82RFT^AXT`=*D>*h-?t3sn)fRVO+h=z%bpy3DEb?jgiq_}'
    'cGw#At-T@Kc4NNA(KNIgj(f6jQGWTcubG#dDg$;#je1rMZ_8|+_l<ltLsPJ=G1$|b($$`}l&)^7B(xCmtl>P_=%82=iqLZMd&=o~'
    'dAmxM`@=Q9E>b7GvyRk~EP-DZrgy%XCI`x5LiWJ<S>LVT))c+P4MttyzFjW&6?i%;QXH%1dw5f_G#Rb*H+|EUx%u+rZBi_ISsUeO'
    'BHH^-dz=5PZ<?{ej2&pxIqaDmV6>Y@B9|*#Q|w1<T!1F2rF$6nN7(l51!{(-pye|0`|iYMQn=e<+t*rzIjwk1D6}2J>)X9N^dEdb'
    ')Wd=mS@7fD^;G)h$Nn_|cy6-~t(?N7Pq5*x=o{$~UKNJDb@F?+ezIWbJASAcnu1QEVNY?sDW$ci*);8CZIr`A?77<WzWM4d*`~m!'
    'H<;qT{N3l@7@VJ^KMTE_RzUp?d(Z3jPwKtdtQkzfo?1<Mn)7)%&3jX*8JdC?*5PPhhsf`Gvw^OlEG9G7N$tq*8+jkrW^b^@w#$5P'
    '?@In$+IfFYb^w~9oulGCI}C_UT;;c`-tE^eLetdh3VUysuG3Y2|FR6GP@O>al+x2=we4@14M)?^vU=WAVOM35rF)J%$*Ye$eS4l2'
    '_oQ+*gB)-A6^5puCG17LYyTwM*K(c-&uuyOC@c>8&K(|1?=5r9U<wl*fFYe(Z9z?o1S;^fp`VWXkKFbhj(%uZK@f(qUB|wT`fl(Z'
    '61^PV&(SnA!zX^<E@Xw##Po8eI>s>xE&bOqbr&QV4k~Lx5n8UVd&>27Ufh(c{oxwluF!gSK*{<R+8tyC^1j&SH`l#lGm1H=5t^)4'
    '!^^&NvsJ!K_6BQg?SdzLqjE0IbI+!kyob6HCw2*b68FoyWqX4)woVOiN4-Z=ccynBXgHdN_Ttm9Pi7Af`17wYGzD#lCw;<v=DP3P'
    '%m!<0y9MYy3pblp-hVn{dDHqc?D<{Lw>VinBrEe3hNhs+^leCWu-Ex&<`9a|hWNVoIsr<Y_lIkI+wuE$eE(8@`Evq`$~~*A59LF}'
    '(sZ=#y&CbvOHT=#8KNhMvF!Qbo8HY5&OgqRz7<i$n^wu#GyA@q9eYi$R}9-#`imf%s=adddpGcV_Vslewwovzs>gPp($UsczLlZs'
    'yX3oF<=Z{Cd<{!eu}!RhaeSAomgZ|5O+y>mvA<XH4#!aE`2qvrFT-fM+BA>izB|u5ndqipO}7uD=~@xOsBc*19q3mi`*snUrZ(T#'
    'Uf;N{yUEK{x@Q)Aoy(50VKYH1EBL1G^fFzp%-xqi<IA4wT564c-&Y8VedvSg&uGhk1>-N~Mm5LPgd*%%I_ka8+V;v#e6Zn~fHvf}'
    'UT;HMC5zre8Hc5**yi3R>}HB(|7xh=Xd3q33r2+?9M9AnN-^4)PsV+-6cxzvM(yXgnwB=;lW^bG<uK!{I=HK4gVTjQAY6Pk&cmK4'
    '`m=TsFzLUGfsC+Oex0Z3Xq$f7ca4^0$t+!Nzs6x2R;=kH=>HrepJTqt(p0pS9`)_KW$XOsq__5k^^i2RZ*MzJ`!3#-LK3;@Wjye3'
    'lL^>0!DNrfgHelk=4aWOniU=id*u;ly{pukp()tr9PPWE?d@0&OH;88zHi5qVmoj87@KB*u;(i;dxq&}CR^rxA5t?k1#PgeV!q{_'
    'RsWS|2Ufpt*qr5kmum>Gx}X(Qe%pKG|FA^kxk>i%9_q>19{n6ozH(u~OFBrRe&x=>#c0CXD35zj-p#6iSi7tknuIpX)1JH?-kRQp'
    'ri9bZuonc8-FKh$bc<(cu`E};!UYbCso1^uS<t^+tYk%aA64|->hz;DZ7uvWl`EE+RA#cdl^xFK2aQkBTB2ut5-w($_f1z-xW?Dw'
    'JnOwzUE&QJvVey<vJ%MmgAN*qrmOw^Ebd*i-^jkSubjb}I>oGA{;aP#%SyLegvz=k>uZJ=$+Qd6WOWQU?>j2PEj*Sl@AG;8_FE9L'
    'e5u)*ppFUWeKTJn^8=4jzP8E&Xft&ony!u%=Y31JEv8b_&wwE|O+Z`w`Dovyb5-OJIQ#FIl7B7^e|Mt&<2>FstzYG9)Awwm;XYJJ'
    'X?Hl^BQvor%G;z*%Kg&eX+qjl&V#*=uW+-x{~%8vU$r)6ny&Vs^YPbDZ2x-}Jzt9vha*{IY70K|Rj+wcJMknQRcDLmeM4lnG`-JV'
    'YKG_eaqQd8$l1P~=H6h9&L^>N)c!kUa@CrGLk2@wWDXTY#d0v=1uHlW1>@FZzMQm%r)Bz+Vy{)=$QbH+<54u^sG~-%W#5le!<r5I'
    'Fpih#NYT<tzx+$Oa`gdyXnTVpY-5fTPFoaGD~~@8p5EKNaBbn+=!>^*cmNY0k<Fb?&EeY=`lX$yyFnVu<`VC}Q#^64l?%0einUoB'
    '@hzncWskpaG(RC^nr59CwtS)DnfD$JJlo9+2Bc%=rBX6*SR|(F^TT04RmQ*uzf_SHVo|9dV)?&R(U-&u#}oTozfk3v#F5GfG)|>9'
    'VDL?%>INIy^B^q1h42Z*X)lvPhG(<F^y$)p2WyK%#ZgI6nruu~a?#iF1l~BNwRIq^5hT1T%JMcX#T}^zniGAzJpI0ui2+GCq@ry8'
    'pcW-B=DDOXmpY?nl#XBVq2hVevNrRK_IMpqQIVoxPSzx9v$rM`F;avS;7cT*ZJBeIR-FA>tJ6o?lj>~U@hTcsc}fYq59z#=3ZtnR'
    'm-c;_^_dXIhKmBO9pOSHxpE`b5N@V<$<yqX2gu1pkzQCC)OK|uRUSc(^l{v&UQ(DX@5<HjVH%s_{HJO*FE8h&c6{h<_HA6~hRj!b'
    'z`nA1n2ck~g|<W^yQb;VA$(s(D%RPlHM+M=5nj2%_w;1&RO>X&%K|#Os-C+OATj)^oYA(Pn<bPCSVy>lJ}*3_FxFf1@uRfK#HGg4'
    '=yXGN$_FBElbL*MUb>WGMv9?shM#7O6r9V%5(+`{PzxX5<lpD{eL8q0Q$PY4)18257*N-U8u+-%=d(qEwQxg49@Ph5s`U$Nz<yyQ'
    'I(zC)K!jItipR<zoy}H>^0{{I_<`2^dVKev88dHOnXqEZg|cy}ep*PgZWM%L%cTI+ten?Q6zDS-wMwCxd{bVVHXV&rc3iDd*t{vL'
    '<pC~K94sQIX<;z6*F-cP+ES#(wgmP%^}j4RIq0Z02`Tou<PYk;98y+1Ba5LKiF^A`dI-0+YBJ&}jjQSZQK-sZ)Lz6>l-7)zqiSjt'
    '(#F{3nVnvjIcx-0?kJqZ`iodA9DbUiIIRP_?7AsbQ#6;k+8NAi9?JEC?d2O<x*j~&6YOnIKoG?Kn0dX>M#~k>r!-3)P;a2b4D{j0'
    'g|%*1n6;U<Qtt~xJQWPSP|J42;GwAl>J3E9fTva$wSBuzoGv=BWx=(?beR-s;y`+W5KHxLU1<L>MgA$h$y`id7~(}E`&GW0M9*3&'
    '?}h}hwKB0e^k`{)opclK4Mfb)v$>=m>wKBt=Gn|GuHHb#<nVjRzVhz&w$?4=(y#{4qP}FKKQ>D>v`vSqoyN+P8hn?fuxVl)>Qfpj'
    '(^2{JLgw&oUbwbNoFGPu7zy7~t*#tIPY@%G^p_?L;;C5_14;hX!q6!FzHmmjUjeh`c{X3cyk<>M*^#e+meR{kLVFoZK)(v(K(#J&'
    'KA|Uwkz$P$qsPjs>$Y*hro4z+GrfHLFFCf4k3U)cW$1JaN$LPU^oC>ZJ+4?K=Y_12Wh<jvj4cHat>s+4XLotGDOV*mu{RV>Ut$hS'
    '@7XzM+%z-Wq;1f$Hxwr?`tss^HI)qB%XTK~#@-Xo_|)_Bo}ER_LLYX_5cY>6uD;BC&*nt~)Mj;OW_hvm<Gl=~!0!EC*Tq=5LJ8t('
    'Cw@;bVpGRCVsll9Ba6%-aDEhU5Bi?n^4JXCsR_M?0!DQvy=S)*&bfJL{ZLO34wdxL(|fjJfgGpTNwJ0fz;@K$aK!i6HQ%c-%5pO`'
    '(1_F`amJ*IP2aOKJzKy;SR%{odE2h(UIq@8h7()Dw6q0_=NpFr!mr8*)8e9p(T7|7zDola@-FB*w&W}MjdIht9&Fe9$_{9M%xtFR'
    'X7DP%qZ%-()awuRM&pQQ#cKWZXtqkPYsVW+0v5CyIDMV3H`RY(MPr*I8g^To>c2N0(vrKdhE%AR+}`Gm3-(Aei<Wbdemt0^lC{P6'
    '9ghHMoaIu@n?6s{Vvsx>e8B#p<q_a`Vu84ghc({X@lXeWGNBN<{ABKD#v#11uj&-lH0g!;{(Dn9ctag&37`@Dy37)6*<H#T2dbG<'
    '?UNqMhGI#J+Z7>zh{I52i1gsK*~mhD(WV6!^9ua~^KrRIH_7T#g6A_XJqbcpX!gNs1kN6?im8<%cl-jMP`>Dc=B~WX*Rlku*j@hw'
    'rqz6fqsABcV$pCrUVw1`bM;)uPU#10vvmkR^lA4A03S*z&CERh-<F^jSnSHkN9Mkfh2-ERE#o>Q_JUY+BN4X!Y<82b9)GGy4)wAh'
    'iY<uxWbc#gKzgPso^?Ee90#7wG>*p1eSYvZxxP*ZFH}`~+b{T-&yJ8suIuNyEL_fHjV0sqswY5VOoowuH5zyYm`-Wi*p1@^F&2hn'
    '#Nu!{wg12ga3u{6H**=pm#qWqL^K5fF4p_y<4*+*k|$btftqr{=Te8fl)}MNBRlZ|CT_ZZ!G|<MkL0+F-$GlOb%YyH=1REGBlt8g'
    'me>SV?szox<B?V<mfo+;>?SD=j?Ef7@U~B|0i|kzov`7`wsYkWiqN9xdy}SW&dQ`ySvExDXmMbpar$q6_1ot+Mivt|**yIfXzFxR'
    'V5mUuXo|%^Cb?JUAzAHs6|KbxwGNjl1eWx_^0e*wG_-mxSxFs25n8B_rhbv(#`(Zzx$TQb&?{h58`s<y4)R5VLz*vjaw+nMWZSs1'
    '!K3bcuyOF36qv(tZtIX<6v`UaCgN2GCg-MH9VFX>!!=fNGaQfXWk?ERo{S&`=vVxYt7J2H{13NyEwG_B*v;TY<%98D3f};YzMK?A'
    'a&S0%{AraYjW?lB!6=DWsy@=(Nt53=gddDTzCHmWq9W>TV#*&}3YY+^OJG8^l(kLQiAxD4^4N!7u`SrueBx4q8B;JHm_Y3_Rsa2H'
    'GN!`ftJmyg@1(P&gR2FfKDIobC!;ae&w_+CIoMyA*AA314sj$WT#Ou75NzN-aKc!B0a{8gOPRf^L|YypX-5EQU|Cl#7df)fB8lRt'
    '_L|yyF3eWe8rM|K?b5(a*qvU}SjdIRWGgYaZPcE30~lkZzfUuBFk@Ak+risKTBHLQUD*=|-R9IafNzvMoiEBIT5{!r?^k)jE_;zQ'
    '8Etuh3_UGJNCBV2UeMqaCwUG@)JV&Kx<E`ac#V&_)OpnP3D(zU{@N}%*SCu@a|j@4BO8d3GFYiKLBv>p4`x~37Unvw9dJj1{zAk<'
    '#7w>?vtQKq2{xei0<<@eHbZU~CXvjd7<T=N*VY3SxX%`)0PtN61&mG<ukCU-MM+(lv`quY&D_=N>X;n769;!v<HnjtJT(5!Y^3es'
    'mm12GF>Gwh45l8xquN;g4;~FX;~Sv`YP*%bHcPiHQc#g^TRZeiNJrXM|H&I`>OOly0g+wn2v;U6TP7I#%3Ii=dddQBd5E-q1&=kQ'
    'LClv6j{h|U47Fbg29J|3Q`vM4-X_}?36vjb*{MlvDJ}bp4M~*!ay3x7MFX=AxWQQKDX?c$+A10fn9$QNk9a7)F1G{CZK1<?Cjc>c'
    'RgV}^4KPdAQ`@IlO+EB0u5{_8$+|wp>bLmZrY`dg`U7mbt`FF8g^i#SU6x?m#udKo9JEE@&BcXG{^(bgOTO*(0mp~J*u)1?35WOP'
    'RtCR&^ED3Ahywi$tipgyYKPoN`>4keD&68%XazksEf0`94F)nGbGk^k4nc&kEf>q$dH~DXG;x7`Rj6axy~!Jw{7Bo>h+l2+F{=_q'
    '((({Fwn)5E6dtFHngD`|hf#uxkny3KS=v5gW9=0I&2nbjYW#I+!P)imYp%>sF{ZxdB;=4l`F8ZftDjRCVO^x3(2rdjIBL;H{on+Y'
    '3cqbji$hyCBXX+hl?<<8q;<O|5HTZP+rC=#QIPqhiMu|<Y6)R=X1O|LZc^-idxA8U<{G*WEd+B>zTWW?ZQEevprsI8wDl@lXT`8V'
    'pGv1#c72Mq`Ji0Ka%L7PN>EY6Otds~y|gd`3@yurUYE7JK<kF!H5IuX=eJtzH6aMue%n67-B6NN|H-p+1QgpnmDyv7jMfAYL8v*V'
    'DM@_ITf=2+LjpCnW1_WFDJ7pdgg5erp`Eot+Fs17;oTtx<$1Psg`6i%(~w&pAbp#j&-6@sZ)7E~ZqvYpc10KX%9GmIx)d><<{tWl'
    'gfm^_GJ9{(zuP`yZ4F{4fqZiSuL&X|+b?N6V=j%I1EfQGBi|baI{M(<_Pd!BLbYIZXb&2!V$J_Jv<tViDzCOrv354cD)_qY23wo*'
    'PKd^_EfVG-*O@G3u_?__u^q3XwY5PDDF=|Jr5WfdtS5jmCfdSc&Oc}}xkD&I+h<H8aacFKMOSc0l@daEy-{h1a=w_=4h-WAaR3Fb'
    'M?oH%Go48<*|1mbh9J(UilfE}x2xQhaM%s;f^ZzNwB9_qxM&PR;)u7r&T$2AwrYB7FJ~l;W5m|>h9l_n68X7KTng5TsC4-1?UPen'
    'elAN{<(DoMN}s0UD1p4hMfTF<A9IHQfU0T)a40poH6P2`Q6`$z@ssyQf4P01eqScv!^%)YNfY&Hpi3|(FL^9bel&~JrM!{sa`6ra'
    'm@9H*l>`O54F!x2@5fJ$k6`%t`!ap}$HyNnIpqKyjHxUUm_w}D%kAS&Yb6r)svzdOLIFHG!xh#Y4wo^wJEWi{x}!LL@<Qt8MX}}~'
    'Oyzo`P}a1XmFGve)nBD8Wrw{%5-SQLEv%<!IBbz_WMI0Wp#&30I6MUA5CdpAg)y7T75+p={^KWSFaC0SmQ2eHp7Ym)CtKhs&>}dL'
    'N<U0B<;n#=wncq-jPO-b)(*LBRVVg-c*XT!<zl?ypkyUs7QFrCf3R?SC#*|o^<T`*wb{B95jHYUw>SB`d~k@-P}bh|$JIXeef8gy'
    's5BOGrE)OG$u+K=tRr06jpN5pxtRW7=8L?PPSZLf?+=AI$&f{Q%H`&jR9fe3y(b8<LT-;wIXqwG4@p^cqV<F!-UxzKh{sdVt;tIY'
    'ayTSW6U~#aLR(U~?Uee$5RZ?)5YOkqmh9wACt_cq#Egb`HG+I`OEXIcPxJC2opodHVIYM#uqoiTKbjvpQFlVH)27`e#K8tQxkkTf'
    'Vfw-(UOe<{=?@_h@o{5n2i(B625cB#nd`^@vr~T(mh4t(9E`MTaFBT_kaE?=^o1c_#MSnx>R3o-Fs|OIn*LCUtJVu8E>0WXBsep@'
    '?o>{HC`MI1wm;<>_Gto{zr1@fv?mxx7?gpzQjwsi=|fU%JK5_EM9dM_iYjpQ^zo+~)BVkx-OS1!-qtjXI2F5XurEyF1-|VsJpVLl'
    'fj;a~z=XEGht`5oQtXuVo?ylvY0h|&AVcwHn|Atbe<<TlY?I-LwV0)yFX#(HylAZL7n{bn$;WP^|F|1tRP`=BWzSXEs3J!G(DS$u'
    'QK6sr<_<H4b!3S1bz`Q2KUcEClJVxYY>`B9!JxuFuZ_9Iwytu)*Ib-EdGYQqxBu^ddr`_y|BC;|vZfpQ`V*%|5Me2CH)<Vnc`kLq'
    '{q1-8!yJ=B<@z#!vlcFRp!(iq_MbnAspt+2T>gLg9S&08ZSY@sG@uHeeDat7&19?3e<+KOH2spTQY8h$J9fZ)4(HPZZ)Iyj0CA{!'
    'qiL!14q3KNFdU9}2y?-u^JSVA+u9Lk%x}KX9bx+UceBKml1=9=e;`v0_nj9!9Xw6$zWgp(NV{^PBzK!m5Ml*dII4a1%kS`?nG1)Z'
    '{(i`v;OF1z+w3`CVhb<UvZInfN_RGH0CC+=BeV6&G-n!D*s-srqQ;O{W_xcOA{grPQvlF6AOEy93ozc6iKT*}EK_aaQQ(rc?yVCH'
    'rOs`99F>0lL!qSsi^Ii6sbDycZ2e>4cx&#_iya~u#^Fc-A+ObN6lOA<3ZR%=KMG7XhLJWI%-f&;pNDm;sE;~+2!w@NMwl0mHjoQ2'
    '4gtVeYk=y@lY%?d$`$t5x4*|8wS|11bpp>1Yz2&Y`Mz8}{(X@u#cR&MQ^VYXfF_Ms=0V2DZF1Wp15YYS%MqK{7n@~Tl_Th?AZ6t?'
    ')QsX-?nUuX7TDX?M8Kn71%wQjB0v{xC_u*Aldvv%u`&;z|M2;DN~LoGC{hgo#93trU0j=`)T~pcRcNQ6M^UJ494Cy=Wwv}k->iwi'
    '8+$|TIv8tZvpRz=&dP;K@QKF9N!`<QyTbKk<p#2~^EKx<@_U+Q^T$7~l*p-5KmcPcL>d{F1@RP56>CBOUX=n5Ib^6=CL0x=gx+bA'
    '0rrDhr4*XDpMCyAMwhL@_hZ{*a4dO<J7e^Onh1Q^!RSZgj9Q<9G%nb&O&ylwKmV@y{0DL8szf;QY)7CK&5!pvqb;O2yCuDsfg9JM'
    'ej%-EO4jeub=<hKv>Sw2w)J7-eK_MwQ|o{^(nbeW=4Ts;o5D1GLxo{b4N}k>ek3EPG#4S}6h|f7_7R+eEG5tAJ2gRo4pU>ABi*ib'
    '%d)jbIALW=*|FaAt#$oi2?Fd8HPKN>Dt5`+LK%iqOA=;#;t+F<;4(}?m#Ml0XgN$Unx$-a))A&}M={Ck_Jhp1<!WY@PC534jf3&f'
    'PA|9syDH4}gFXnc1gxrsnt9wOUgb-(bqz3g`~n|`TEh_yHcKCz8FXMv&WV{+Q`DF@8u@MQjDtyJXIy)~u+d8mb;se*w@pwlEToy;'
    '8;1};5ZMgSmgIvwJ9fMRra&mb5Id2MUi}}3-q7YF<h(L9oXKlKK2x{o7hEr)R+lSNC@5{{afpFOabqqLw`R?w5r-5|Y%>BYKhktI'
    '?g3BRiz{SX#@OK<;dSXX<RBUfn;r|n3I40cKdm4C^yPO8lO-)f-O0L4Hl5J1?D2dpV(d0vrA5M`uL%KAS`q+=c1kb8p0aYsvg-Hr'
    'Td>P{{P#Hr|7YspTxzWC35uj2|GmkU>=2N4%a&ADJ`N{i+vc$TmvCeIh(iKobAeU0jM5v|kapKUmfh#b!Xe3?ugdEG7#HC>u+!dr'
    'vAx4kTDfDKSZH&lk>R!3a74B47?Yk3A2ID47h4X<AW}X)v)8>BRQZTe;rj7U%Xame>oReJ7)f(G;hpG;4~i<6Y&#;3kW+gmUlRa~'
    '^^?ZT)cti?xcziDgi-83io=t~KRs|NEgzH{MI0xtIC)*=*JhqKu531f5$DdUTFUgLY%U<7)Aa#6<^j@`KHh_&aXg2V9YD6@1v;MS'
    'FRK{aJ&&0x7uy`lXkMv+FKiN&^97$d7Cda*4Usrf<v!y)dws~W^Lc4SE*lbW68T~Uu&XOH;quNLT$yY0eVJ|(p;oud#9oFb5i^PB'
    'C#P7MBz&ZWwqeEN%xWNg;}-ic`-JCbA)2ff;rWZ_&>t$8zj&VDP}Zdh47K#mFRrZ6bFvv+<)5;yPr+I&=T|SSVfVqyTpM!Rr{I9#'
    '%U3U0$@3x^&|-PAC*QvWqX~za@X@)xz>tmmz9hfO)x@-QT)sKhruatc_b-mk9ksIZbzfhgM%5;L_3oUTIoZQz<}c1uQ%v)o0F8nM'
    '^Zv={JM2)))c%vD9Sq7S>*SDkk>xru4xx~UkeBbIt-O@9KbDXSYbb)aT9I^)uDJW%;=-qLVZD38WhQ>;l}%sD-Ly!;C>iqp$@@c`'
    'tebRO-j)ub5S!(<FZEFWqwKrN7O61b!j6@<k~tC=;V!K}w3u($Q(u-hDaNYG#bpA`sDbZOo(Ugh9pz4x3)8J8y~WjF<&w|k`8O&t'
    'W>Q|nR<82#H6J)Fy*2Yh1+&!kAS^o}8=IF8kdD2U#VZXB{e?ae?G2QOdOiPvvtf<l%ZOb+;gP~UhiwJO{(^61_lGljtY1OFFV?1Y'
    'yl|p7vL85aQf-@QTw&APIM^eVBuOdYToD3@xi|R04bbHxm0dJbc1Vhz+3$rEbh-RwY6sG196?lw`23R!1gIm-(NLM#fSo7nYZwmX'
    'ceOkM90v-dOayth{8}CY?H6HdEWZPF2$c(2EKlo{ukd6dnCF~4YD%`7Di-uXP3T-FJb+Ngi$ay4`Jhi1xI@za5NE7d5W-EfSz0?X'
    'AL+>PLFI5|g)ZIhhBHFT<H_U|Y6dYAzD?&j=BLUPc2y2&(nm5{qXsJ1izY*^EI!!xy)(wDTo3)t7B_E0ih&IE5V<z%=Dlcds6_R7'
    'R`!AW{lfw`evRvmyui09k9nMPZ;Qqfq0F!&Eme<g<gQ$s#+3!2O5J_nV&Y``Nuyg=*yB)R<3!^!U8nbD<El~w?E_q(CMk|dtfO4p'
    'k=f6;)Ui>y<cIogIN3kF$=8@ED_8kCPVkmNHcg+B#>HKwbQ8(myF-5chsFIiU*8vlv+I@NDA5fV#UnmDMT8N$w#-lI!{T89ng6y='
    '7S=rZ29%?a>}qb!cB@FogBAG50%6%bU)^W5Gm52Q*c{@ZHqEm8?FP{tQb18;Q}8KLEBmi><x-;wt^*Z9$+z`=^<N5!*6YB+dM~+?'
    'Pt9+0nSXf~xf3vwIUQ|AB4GHvNMYHcDxtP-gp65ejCIFqOU+O<f#MAG`!LR(%@Uj@T4y9<7+MFIIBmaQ<|~ulxzu<#jL>lafsE!I'
    '0`<S_h9mpQd{SI4pya_J1i+Vb0N_aSKE10m-tvrPG7q(cXe}N*EeeMu$fkw|gR(xwQlN5$9b?7>n>&74t>+7BkaFqqFp9C`5*Q82'
    'FV@Kl)x5k<yS_1m0*4C4VZ|aTHq@_C5dz={4#1eQ1;r8tQxgEh79iyd+YdQ(#>?LA4h6ImFdmM>>L()%Pg$}>cukCl6B=j+0D=Zt'
    'dRyeTRLe|U$1iZ|Zv&k2r_x^2J89Hydh89yzWrIhVlA8s+6_Sz+phS0QvgfZ<hhhU_-Ojwt0&Kz*PPY3+4cLfp2P90pkFi(9xHCw'
    'AN&7*W!L%~)p6zjm0SKovfGm8{jh5*B_u!sNme8w49l*oXXZ+C(agQ$`;ZX3sS<Yl2zFvfY-3^@8(V;Jj048RLKyr(-h6ZopA5TS'
    'Mk!0io7(?j&!g{iMwk?6?&<E|={~o+Z};ifY24VDCHO?-Xk}mnB<aBn9RH#4u%{oKbTb?}t%KwJxG3r#k_+KU$(RG@{0k+9W@#M('
    'K0F5o)IK2T&K0q%WCpyO5RY@~b`TtQ<x6?C&I(|>(aIgMmM|m$B;CY7tp_k*?E9s?XgEQ5!pZOg!SU7%cfVCPp*1qKLDy<Dy4}oB'
    'W(L|+4LvMQLQd)WT+&70EXSV3*vF09l3Z4)JKb(#z@ZZ6J2Fhl2J{coPd(uzIF3#aPWKN^VXwOYO%D!8Ln;T~09l~`%<vG78TpVi'
    '*)OviUbBKtd~e@eI$NT7ZsgsA^WO~#9j_jxa%pI+QL6>aUeM|HHlUM26)_-i&|SneQ9$e)#O~L!=M5Plaxe~|ZMc9qFil(2Np}B<'
    '=d0)d3xv~N8Z^IQunF#v%w_RbTSko!^KK0;<&er{3+WQoR=_-s1>iUqZ8Zz2T(%4feu**D9D@H_EhFK`L3DIqEFdR_d?PVKps?|k'
    'mPvOGnnT)p2>7QDKtHt5kag0)LMoSsSaEm(nCT&95hoHy(hbc<F_q)Io0-5q*)(;>(e)UaD-<&60;fFl3<e#?j8zX@&?O`35PE2q'
    'n*(jufWk5TL*)@CyaaskoFZ-8X~+s4(hLY(0wS#r5JNN@0)kXsqw2W{M-GoGXSh5@p=3ub92@X246}HX4u*~4xgU6A%W$F;+8{3#'
    'xNeQY+mC`)O_d=a(7J0$z4`batP8ZQMLlw5T*y(OqgcGvx-n1NR|5)0G3ip4a|b78#tqC?z5ymA^QkN-qg-widvNKrV&hF7Q3}T('
    '#T2JDF@hmW+K6nnoVsD_UCw-}oJtot7bo^}@P6of_2oF7PXnyL<uP%X!wy?$Q#z#bX(->Us(Fy|({;o0fAhH7mFBQ1$b+f6RSVnq'
    'xGRrFb~4<W%tFb|>UPt@gUJDr#{-xpMjV3J4jE3>GHLxWLgq8Ya!%#@5KgPfhB0T^RKKEh9!*(fxO{n&9JDI3W<@CwzF1K5PmJ?h'
    'kL$+`oM(yB`5dm^tFLvI7Pn<hhR-}?cv`hn2WRk12p*y3-#m6hSyktc(EgAUbUAZC<n#G-QMJXR!+6{oKIq^9YHA^$=1|&I2zkXu'
    'Qhg#{C_o#i>d&y>b_~k}s$Fqcz5sn<f%Ew3DO`up=ds)NpEy<|qaN6X4Et?{&mDKc@C*7&RbGSGxkL3c=Uq|@A~fiY`E-`Q)I(6q'
    '4lP?v1NZ#~1Rl;OyL^Bc8O4R;C21Jp6MCzBvCL8p9-!uez6$@DFBQwQ<rRB@!?^LpbiL}ra+E5d&aK)DoEsZQ)uLMW9Nl%DE+?b8'
    '#3u)7zSDG;8=!U?GU;M0OE)`+;~&4h3n|86O*_nnhHTwHOA5;xP)_Wi{v(3WVjA5!jj_<oOx1&~v{~7>5s$+6PnZD6fo6bH8OV-{'
    'VrUS9?1cFQA@Ce3A_{8K(sDMgbXj2lU%e}G+7pPZw5Zl_tpr=r2YF~2=O9}Wn6j$%xMhiMAL1!09$I``)a?XQw-<5wIfq9KH?CUR'
    'gg$Ru3C>==%v@$>JoO@%9ca@w)?+B;>m^xXD4${0lrm7ZXw>w03OjfscfQEnG;<^yHE1$wR*Xbcsm$+2N4(jH+%Xv=0R?Jmkx|87'
    '+7=?n%<4h5Tz~<I3fRMoxm3J3^zv+Z!i>L1FF)ktu@hT5z*d<Xai0K0HkIKTMT0QihJqQBHZBIm9EhYNvj-0=+ZLt{k?2m0L{v`I'
    'Hrn@VyU<NL5dslK+}wPSXX<d#Yyp>9797`KZI8Nh`7AfwJT*A&*~cxj1}bA{m7tej8V}xPI2m5ZYD)V#9E${8T|UfHWYM6Ie~DHp'
    'B*mL>FtWr*+$7>H)M?5qAQ(~R^l2K~sV_jGgq9kU9_d^O^ev7voecp|iZLoyn)<a9S&{T04pKmQf)mDjma!ZTMdMCJrx{HrqiC7I'
    'j8cr@62Z#&4BCGQryLVbMrT=KK<_tBoRACkAUx@2e2!y>T-dAI^V9<e1S9f{z$ym1<S`kJj+1W2Lrs_+VtXKXvK>!T!H8-Bp0?rC'
    'ck<2Vi^UQuFUac~8`NlIq$gMtp3GTh&a4j_me2qt7~_7#hbk5FWqb@8)CXND&Y19I&J1&+g*aP>whQ!VCxG<uBCfLHO0#*0hUL29'
    'n{@ji57~yF-9z(|N4y5jYw`mIE1+%XIh5ACZRjeOBLpHcxKNJ>+N|OoGa7iobVwnlTvTb`ewB?2pz-r6h#~+|$m7@<AZa@8TSdiO'
    'JusBaabakQm!rLTkERx*G>#EzWfgJwfq0;BYJ2=mdkJT@kmV!fh*o=msaXpMKxF84Z$#i;Ndp&2WrQF^S*3{EB{!~c=P<6TP67aA'
    's1pHbnvz-+{>|dy7Hk19EJM~mF4&|%?*ny&h-?8A4BUr`S%>p*dP_Iy&N%64d-a-*_6?k!{gIzPm_0Ok&9e`nRwzs_ALijSvHRXD'
    '8`X^)CKF`%2?0eeENu3N^#&TbYC?^`1(bvn(7C)S6l{rytYeUp6Ctu>xR8ZR(cThUR;-E@r2tc)sSU)Cq1DF5)kQRy36wzuKzI%X'
    'A$c}^NP7kX0ulKfS47%LXXCzt@R`Mf6sj`QX1bP#)lWSr)E5DF%9$sujSH?mk88>3kcuWC?o&cwns%k&$i<0Lh@owFSTF@#;kBvC'
    '`A^*XONXOoM<I@s-%bqKmT^2{S*_czm?;$LLMmj;1dKSlmf(wdF<X||vH{x+PL((b#)K!cVy;fmj^2s+`sVGIp-GEwZ=SE~aUWcd'
    'E8}Vja^VRaVEU7UxQ&fZOl`#5T>m<{rLFE!n2teuESf@|bo5z1Vt_{<>)Oc14H@GmPfNxb3$zDpR@t8Y>jhIAlQ9d)2@hZ?7IK^x'
    'wuZk1AwNQc6oy$xmkek?mgrnJA|Xr0HrFqpH4024jBiY`g^E}b#X<p>7iZZ5@0c{Sq58&$UW^U>q!(u^l67m$Okf+?_&}Ta<_f%Y'
    'h#7$lG-5uqYnPh03AORxw2a`9#`TK~7Z53&($aQsu3tyP6hRc^DPvy1SD?wHSvI%(&1nOwgQ@MNf{ko++mEHW8-F6q<y1aZ=0s^3'
    '2;v{YLkIzp&f>gnmfw|zhIAHp-XpW-F^7V38E42;YE>0bNHHkK@sS;xx`#D9LMRBw!~3}nZIaL8Mo0xKFbtZHk-uJpoH-nS?GX?C'
    '^u)<fWGpfx_FGs^yGgtVsbE~IaBn`>xEY*DjgSn>bFt#_fMGP30HM6P6?Z9cn!spDL)GGWX~by-<YL8rnfnYpsB1(B1>x@lZM+=t'
    'Kf4&IV4UFvviP<D5iCRq1>p>*E7oOG8@7}|7DXu#XLpeou|QgsB%~CGvlch{jzBf48`?N#D`tWAvyq|kp`Sk@Kt;jXj+=mI<g%(e'
    'A*DcEad8hNi2${+6(bo|;IhG8g0q<17`;z~R4^`;GU>(IK11>`aGz2jE|D^i;;_D|l8w6*n9HV&XWpeYjyr|?rvh-Pkoh9~hBT@I'
    '35SAW=^UhwbVknUGI(V0pfhPT2bEztvnhiIhSIf>5K5-QEgR1<sRx7>bEGjJRQBB(Xn-d|WHPBz#!tJ*8|#`fd~$e!!|_y4U8i$F'
    '{NPZi4Ttvjm!X*g@eVGc(EOWAf#_I>Dwqya&dWtTd=dor<0uH31hmu-29|I};LtQReY4VVaAw<zk%%ID;fL5<?X27-`>ejbmTBQ`'
    'vV@b+*y$W%Q?xT4T7s0c!zd&Pg<E(JO)Gn#uGf;g3|E&42X4hqVIy^j?YT}u&Uy_aLLefY=eNKj+6O7@GUlMqCv)lvC!(`ymXA$V'
    'L$Dsj>M^8>m#o_F0_huiL#J0rI0;=+@uDu~lBPz#7?wjF=MWpR9fX|iGx{31$<yd^5*p`44zUH`!Cib-fgco#-N`ctaNV;Em7+u='
    'RO5s^79oPL09eA!^!tuUzF8_Df-oP5r~WY9Aj_owGYE;m$fh_hsq?jcAsK{6z;so8Rs95hAplPXOu`_KFE<aVAT$CcBfQ25TQ?&_'
    '5N00c!NZLF+sfN8#z$%wJ&UOfj#3Y^!i`4Smv9b0Ac`q6Qh#`lKRYUu$CA6fifOVqbC`!*|8*V{tx>FU7d?yVEGm2`6dMw1qObof'
    'rt>~K9bfy~$~haYp^nR4^ekp*-w%eT@Uw;HufAlsi9@Nqy^C2~xu%rqyVv&1rMU=E%mvv&Hxbq4oID|2ZA8}a*oo!2JNcp+SI%f`'
    'H-_u7`OQh22^`wsstdm|eF`L<E$h96?(!}|bIWBw8|fRMK-bWAYCYj7mTCXjVIHGH&~CP{8dAkF&1oH0!=D-%`JmrYDwkF-ju}%~'
    'PM){#;RQSyRX0$s&9yVy=Gy6RPBsiEaEw?RmJMT<f5w$x9~Hi*n{-c(dT?lt1qZP<*FKiVj^PW9s3#*hDV*XMtyJQYba^m`$_%nL'
    'zPWbAIEF+W9~@rf@B$6%(9{VouNYJbyF3czTq<8wpAwlNdrp%5*?=h1AQ<DE=`Z89T)bz*qBf5oxRIIqMg?F){xuvRdooTlG!sCx'
    'Dwu9i2q}hT0~j5_@HVdCzEB{@U@c>E0fwxQ8db|QA_Rl-0f=ns7&ablGGZhH3jvS}12-#_Qa~^$%n4LsPrzqVJ7GjAhLr*s%|Dw)'
    '-vP8o>C=4Lhmd6-NxQZzP{ZlE44)tnt~)9a*%WMIS{NE385ooU?QwM-*{tv`){taiPzq$df7gtIQ?C#i-Io@3GDA=v*nU0j(M+uo'
    'r5F|z3Ew;b6^?Qxq!<<y3OB&CwU~Z6I4BC*o9y7RNK7K67zTxLgm-rBwRK&acIh*T(&a)ik5fWNcxTsvC3(baczqL+?Bgb!<zj}6'
    'NFU+dXa1h6A=%QCE<CtPH+&u8t!?|zrVDDJ0l|nIBXH+y%WHxvL%VUKG~@D&D@As0aY6|vqYI2i%fUvoWuXD=fM5jY3|6Tf?=T`<'
    'iE-(02N<UlcQF=f>Jc`z;)jM~#crPxs3o{4a75i_^jKFt0aF<l%8u~0MI>*Zio45MPNg`5$K&@7Jn~v7V8TX>m@xl5G?X2k#YlRf'
    'z1WO;b=u`ATV5m1k@Nu;T0J<zwq+jY=BY9o>Mk)0O-AA!6BWJT#_2NdFi@`?+LVn>e02GgGilo3dt_W)FN4;#s1gQLIt_Yt9%tE('
    '@NtT9qelDDBGL5lD&aVz%uGeT^awA*q1|}A#UR4|s6dE_&hTMGg#=dZ-tXl{Y$ax+E%(kMHV?5>yS$JIbw^|(GXqW?j{;$|hm`r}'
    'qz|yrg4Gc|EfNJ_LB`YDDTpG;a3t9{QkB^bp2Vn%Ce8K`s?y)p7Sg2>E8++%<02t$&%<@ZkV>ahc|R&PuW!=^KL5$#P*t7~+7r)t'
    'y1o1?Xgbo-o&Kt`_{5Xi6Rx!9b@y4LCMe*jIW!@@U%R^X&K=w}A%3{~J0kb(77t&&PUPMxf!li_2h8C;Vp#WFr&=e8&CwY#>S8=c'
    '%{|ismp?YH1HF4n?6yHaX&g1D4vO{%?Ys9*-aFY|yZ1V7wiWG<+UxgL+Sl%#ZQp5MJ8JHq6x(MnZom8KQS-o*`1@-s|M%v*fB*AW'
    '|9kT)q%a{mt5-X#cRQ=sI;*RY&OY(r#rrq!Uq5P24~qMjAN>0Mjr+GAymJ4~4^G{`a?~8$!=4ubb@~2v`1=G8If|K$uj~apA8ziO'
    '65qc0?QQt?>9=2e3-OGOiSN#Rcjdc}zdQZiyJ+xDbk^SKtbNp3yVkk2(pfv(S^Kzi>(@klh_e`C7UvyZZ9+Ej0Fu~x{n`&FKRRlT'
    '91uTVI=8*{=cDHM(_;JXjUUf`j2R5$1@Z9W*ALIWPOelz{P^DQw{L#QVOg>L*0mqrdWpj_V*BQ~?d$K8D^nKVub<ia?OAq}#MbJS'
    '?Jq8pE1MBp@4U11<$D~K6I<7>Ln7?TLYbcOQ^@2o?EAHM*#)Vedow_$#nxvhw^o&8Aj|dl{jgMyT(5FiIxV(uz2(c2&XDUhcBRT<'
    '`|}$?Sc+UKEDL-$zYM}k;^7xJx4t~ju7cRQ^|hZ~Hia%<&U9Y<@W$H@pMQZ<D2g90y}osOosn7b<IBI@T3307@9>+gyLb4FAeNV2'
    'eE9owTd%KjL}l^t?j3kb2190?{>}DzC3s2vc>Bzccf%ZqTz&2A_v@cx)$PxfMEhN=z3uh(=U7$IuNeB>ZGTSBYxiE)z;V5O8_1LQ'
    'p1=1RK??=ZzR<n~wS4{F^L_32+c)n$4}UA|>-S!O-x~zVLK=Uh&*3Bh@3y}HYK3B5Yv0oNOKIOCXfZ3=A42f+48dpnj<S*ob@n9H'
    '*|pBv%YL;z-&woRS^HCG?eossxy~9?;g8gmyuf+<iOt*R3^ji#X6hRsn02jH-@JWB8`-@52V5PvO0$;mi42QTvxb{D@LL~0EO6Fr'
    'nH-ZNV$x_BEm{XNr}trP-a7Tc)_WHKI4(9<&TX!IwYl=f=E^$J_?3@{&GRdp=ilCZ|M#2c-`YHXd-MFuo9F*>)EpZWo%M^I_0K!&'
    'm!Tb*fOZ7$(}3}s?Kuw4)S;m{F=I3>yKfA&2q?89;+xlWys_6Doq~`5e_q4S{sGjD-NT}D>C?`oyPZqVcP@QS#HG&VmphjrsmTN4'
    '!QK0p|N9EGAD=LOoEsEqIo2VHkMVjtF%5&3jVtrejGL2VV$y2hHaBzp88N<bg|;M8Q){c^sL$f|<7(L2vJ+cdQ#N&hw-dVdvOvAj'
    'lk>Xp?1liHxdp0(h_uYMYg8Nhvv~RkbPRzP2;(4f`B}u9ma9WfH!SEkp0q1fY+%o{|0tlTwLMXH-Inv@z<}*I`tcU@vi$(*x4i*)'
    'nEH}4KtI{kz?|1;^aD!Zp9uJtmX>^ur?ed-6T3YJHwZWyc69T)iR-%>M(qo>fR}mMFa~j<dPBAT3jW=siVbxZzK~N1c`@CP2h*6E'
    'o+e@Yk2f1Vgp7kRd=gDtI-o3S!0OA<z<V@A`<?bpOtyWkA7pqTkv3seER<v-xggvy=d6L=>DY$Ef_S@qT5G?D4Fh$0&$ri-<zi4w'
    'oSm3pW<c7Y#VzU(drd#y<82j7&8j*BI1DGY{<;f58X{4?Yfzoc>as76D<KMKEKWlMbRi)EhWT&1nCX#V1h8`oh6#0ZP97KV&Ud(7'
    'yZ37--1U1WdlapYR?+rLr`4lOqbM;2U%VmBKL2CUmT*V4N_~#D+%7<#uR><u;ieE<V(pPFZV$=)m@v(d?)hCrp+ap1(m`UU;@R_>'
    'UNh)kvxWv=YfFDh)A4jUd>q!iEnD?v%`@Q}Hs%by=D$T#uX!gV_9r*nU)+14{bl=_7@Lhs$cTQ!qSBI$WKo6T-T4JIrJ=i81=PP9'
    'IvfK};S<UipmstxMf(j%7(S0jS6qbRi&Og{f(DPOp}@eSM}uGoGGcjP2iCn7nmyGHqfvn4+62}tN4FP^Dr6a3r`77ZtToWGUKKz_'
    '4QimHS!N@sdsWj>N-K0WKc2n)!<{n%^w<;iSaIRlNKy+@wVM4^ld{mM+E$~{_lSn2CtLW@_hD<?urN;}pFc>{M~o;J>T`F_fOMdU'
    'Jg!{i`434nY&G#3nJQ$GtItD*Yjb*7wNN0(sv5ex9E$YA>fP_Z`r~6~6|?_CLQOMIZ<$)U)oSQ|KCQ2BUpvz)pHu>jj>g`y8V0;@'
    'vfy^aV|PsqJ7keGjvFTEqaQ-<^vV<p#|SC5Ieg!$zEgI@!D8BLwHolL2X&ci@KYN0yPE3Z9jz&sHCunqgQiV$yb9D#qeZqX{C2#q'
    'w`2>ngYCP&+rISzSN9&W`Z#>`<j3iU!3PSVSY*SxD~-mpbC$g%?b@?PkJkQq=h!CIHwo3Ph0RLvLQiR?6?+{`KMn)lYE=Ge)m?;9'
    '%V!TSzXV0yQ+%#NfTPSy3Qs!4Q3}TgAVAvx$o+~Qncy)vH8Z+Xj61%7FJ!uq6)4@?f7n?-!1R>wXTLypCECCKyY_GY^os$N9RvRv'
    'hD4+V*?+!6+)7eZ4WJtdT0!_(2!wU;;{iFhZ+^0~v<ULQgrvk6#!_*GV4+#EK9*BG1|AXV<A`eDRRp>io%#OOt6QJ_rAM`8MEKS8'
    'PzgeWn9-|s(`s1r%Q02+gtRKs5)V(lv32^D?Xy?5PhAu+4oM`%D3afq@5&So4YCCglr7wob$uU+xQ6OjoAj{fMH3r%&|l{c4ZDr5'
    'zAfIP;boq-6oV5pgHwZAFxC<<@PYwBG;K!u4KHOIs2~f5Y3$H4bu;wr%<yI`$Bi|R%-IL}gEW272B-H7PCTAiHP18@_v4F3@dxd7'
    'LXu->6TuC#X&euUKb|a2gg(9$`#B+v*mlzFP&91odMI`^-8B}(F#eK;lMs^9A`GQi0d7|gbSs?+TsQ_d!-^I36ne8|!6$;h@zhY?'
    'rcj8a*C!T+fkG3iT=1G^twmO#<RWwz676O~*WUD?npAWRt4sLCu4fspt&16N^Y)vDHe+wD-xjkIV$leP6%6TL<lfme%)X{&^qF<('
    '_E5OvXdLc{Sx_x-9PQ}6YAaqHQ8x`xXn9lS1nvq<ir`~>A*gZbk$3{fqpe4$UxRvN8)A6lLla(q<7y&l4yHEa(P?)9ALHE@In>l$'
    '0#3;01d=fULd;{9Ko`T~<O1F!hxhV`V8)bYrLK3@PK%il&_xo82BYC^f!=BS-5ZI;Y=muY*9XzUTSz1*I+5wzwNp43Mv^6@3DESV'
    '9kV<e&8p#>C4`9s6GBA0C6u^TVKKGI-P1d~K0x{{8{ett$Vx$=PqI*f^I=syre?YWJyf^uC`kg<{ZwpA)~d94<qKLtTYXI_cJmYO'
    '_Lh!>*0mv*Ju!Y*G@V!y3eQa!wU?Mp{jGYhA$<bO6Nl0H1gbq@s}l^3)dVAUY{6_JI(|~TC}-IIFLPtsdtl$i!YRhfbq7J`Y+d*H'
    '1+82A(rPnS4c?XI?ICEC(?uvH?RR|x72=~R*sIm<&8_k`*?$@)4KZx!L731c>o{rKLPbPOjtFQqqn!>;boKj8{m=sR`Vx8r#Tcg8'
    '2mR%|VQPEKdHgD2jME}Zg7d-G3F$k~?}|x9XnT1U*+OyVj7IEbeKfseO9A`Prw=r(Wy?%{Ha>$=zk9JL4X@{LqU*EzX#srk!%EXN'
    '&RD27bsMi1bp)E}v9%edW7$u0n*ng4PATqG3A%t{2=|E8K=0ydA3y(jE-0uDwk?-rt+p&SS1xa^ytBFT>E_CNn=7X`S3VQt<D$77'
    'q*C#0_<93|K$?Uwy<lQDc*gYNt~Oe4peiNy&_f$vCbQ}Z39y>=F>uEbq6$}~?T^1=rPvjXlI{`X!iKb5(6z)EKUHy!4MvMgVW<pt'
    'EUGRLM(Om;Syhiz@5lOLTwL@JGw`uDpg-}?rh&#aCR%RTJ-PiZLHgZBPg!Ds=t@egQ4ZrL?Kd)_uh5E&*lpRSZfUz=_z(K2DRxgp'
    'bEQI|6%|OjOvUUePH&{Y?i0(It{lM~jNUP5@I+_z#m?$yoz-hvXZ1Io)pu#Z_;dIbqZ6WT#MOPDE9e|5wvJ8z{G(<CABQWpFrbZ)'
    'bwEGY>S!Oq?yJ<TmTZ8$mpT_;>8yU-S^c`R`ljZuaj$hQ{ubQ)B3C;XU+t`Z!tc`KMO2)=Kz)?G>0&C?s~e7BNuq&fYk-A;%%-PS'
    'MeRNu>tJ*^#RKZU#<zqi&u~yCYgWVSb8Rumq&9d=n$9=ZHCk=oxD1tZN<eTdBY6(NwFlro4HNY_={4M6K%ez5^K^qouk3#et{D%8'
    '!A?DFZmOPb<3KH{m7#HUwMh8jrTdq~=#-d~@fim|z|TN$RUsNWiFYzUyU=5Gq^Z|!@!-V=FW<l3BMA(RjW>I!BuU645|fRlbnIn+'
    '@$x3T+9{13ryjiW;6<@#pOA?{U=G<>w!CIgqm?GtOPrrz7{tqptJ<FV<(BIU=}TAFotCXbjF1^O?thHJ-M=Bm2a_`SxShI~-WZiK'
    'n)s|%6Dd2o30jbtR*wlW7pBNzJEfHj1-;I!)-{SLvCw%88ZcRt(4uSm6*>Nl(BrC}0#O}q9;dv653LH{)DF$fPcRI_czoG!nIm6n'
    '(=a_(@2f2LF%@WA5*kpM&WOp43rJ}|4o)Sd^ih<mv~gi_02GIc<(V}qXEh6NyC7OGbtD-9&xE(|{+GI@hAdC<rQkJaC4&#OrdJ!1'
    'jX2YcctzI?lgtb`$ii#v$folYyjopX%ju)2gSyAVKCosj!F$VE|GaL|NEJpy^Zt@+&4ZRN$(c!I3VrEJUn)0~DnFUeJ((}|XY;vo'
    'Df7>%)RWMn7Rz&`xqMldsdTkc$)$4HQe`e($`@+2LNzltmr14PQdz)Mi<w#~pG{RVg<L_(xk4(d&!uuAg9qGX4T>c_WYu(MaC&HT'
    '^dFSECwoHl{FAA4e+Dm#Eh*76I@&s(%V*0)S*@h<1zqB$OSlodk}t}+Y_VF&RZHn?xm?6k7x`4Wq?h$vwyc-avX&KDy7=IUU;RHK'
    'NtM$'
)
_EMBEDDED_TEXT = json.loads(zlib.decompress(base64.b85decode(_EMBEDDED_B85)).decode('utf-8'))

class _EmbeddedFile:
    def __init__(self,name):
        self.name=name
    def read_text(self,encoding='utf-8-sig'):
        return _EMBEDDED_TEXT[self.name]
    def open(self,mode='r',encoding='utf-8-sig',newline=None):
        if mode not in ('r','rt'):
            raise ValueError('Embedded catalogs are read-only')
        return io.StringIO(self.read_text(),newline=newline)
    def exists(self):
        return self.name in _EMBEDDED_TEXT

class _EmbeddedDirectory:
    def __truediv__(self,name):
        return _EmbeddedFile(name)


# ---- Embedded geographic targets ----
"""Offline geographic targets. Codes use GeoNames admin1, not ISO 3166-2."""
from pathlib import Path
import csv

DATA = _EmbeddedDirectory()
# Google News edition support is narrower than the GeoNames language catalog.
EDITIONS = {'US': 'en-US', 'GB': 'en-GB', 'AU': 'en-AU', 'CA': 'en-CA', 'IN': 'en-IN', 'NZ': 'en-NZ', 'ZA': 'en-ZA', 'NG': 'en-NG', 'KE': 'en-KE', 'CN': 'zh-CN', 'TW': 'zh-TW', 'HK': 'zh-HK', 'JP': 'ja', 'KR': 'ko', 'FR': 'fr', 'DE': 'de', 'AT': 'de', 'CH': 'de', 'IT': 'it', 'ES': 'es', 'MX': 'es-419', 'AR': 'es-419', 'CO': 'es-419', 'CL': 'es-419', 'PE': 'es-419', 'BR': 'pt-419', 'PT': 'pt-150', 'RU': 'ru', 'UA': 'uk', 'PL': 'pl', 'NL': 'nl', 'BE': 'nl', 'SE': 'sv', 'NO': 'no', 'DK': 'da', 'FI': 'fi', 'GR': 'el', 'TR': 'tr', 'IL': 'he', 'SA': 'ar', 'EG': 'ar', 'AE': 'ar', 'ID': 'id', 'MY': 'ms', 'PH': 'en-PH', 'SG': 'en-SG', 'TH': 'th', 'VN': 'vi', 'PK': 'en-PK', 'BD': 'bn', 'CZ': 'cs', 'RO': 'ro', 'HU': 'hu'}

def load_targets(countries=None, include_regions=True):
    wanted = {c.upper() for c in countries} if countries else None
    catalog = {}
    for line in (DATA / 'countryInfo.txt').read_text(encoding='utf-8-sig').splitlines():
        if not line or line.startswith('#'):
            continue
        row = line.split('\t')
        catalog[row[0]] = row
    if wanted and wanted - catalog.keys():
        raise ValueError('Unknown country codes: ' + ','.join(sorted(wanted - catalog.keys())))
    targets = []
    for code, row in sorted(catalog.items()):
        if wanted and code not in wanted:
            continue
        targets.append(dict(target_id=code, country_code=code, country_name=row[4], region_code='', region_name='', query='"' + row[4] + '"', language=EDITIONS.get(code, 'en-US'), edition_country=code if code in EDITIONS else 'US', geo_level='country', catalog_languages=row[15], continent=row[8]))
    by_country = {t['country_code']: t for t in targets}
    if include_regions:
        for line in (DATA / 'admin1CodesASCII.txt').read_text(encoding='utf-8-sig').splitlines():
            code, name, ascii_name, geonameid = line.split('\t')
            country = by_country.get(code.split('.')[0])
            if country is None:
                continue
            target = dict(country)
            target.update(target_id=code, region_code=code, region_name=name, geo_level='admin1', query=f'"{name}" "{country["country_name"]}"', geoname_id=geonameid)
            targets.append(target)
    aliases_path = DATA / 'query_aliases.csv'
    aliases = {}
    if aliases_path.exists():
        with aliases_path.open(encoding='utf-8-sig',newline='') as file:
            aliases = {r['target_id']:r['alias'] for r in csv.DictReader(file)}
    def phrase(name, code):
        quoted = '"' + name.replace('"','') + '"'
        alias = aliases.get(code,'')
        if alias and alias.casefold()!=name.casefold():
            return '(' + quoted + ' OR "' + alias.replace('"','') + '")'
        return quoted
    for target in targets:
        country_phrase = phrase(target['country_name'],target['country_code'])
        target['query'] = country_phrase if target['geo_level']=='country' else phrase(target['region_name'],target['target_id']) + ' ' + country_phrase
    return targets

# ---- Local publishers and native search ----
"""Local-origin publishers and public regional search interfaces.

Registry candidates are attempted, never assumed available. Publisher country is
editorial origin, not verified event geography or a claim of editorial independence.
"""
from html.parser import HTMLParser
import re
from urllib.parse import urlencode, urljoin, urlsplit
from pathlib import Path
import csv
import threading

class RegionalUnavailable(RuntimeError):
    """A query was skipped after repeated failures from the same native engine."""

class RegionalGate:
    def __init__(self,threshold=2):
        self.threshold=threshold
        self.guard=threading.Lock()
        self.locks={}
        self.failures={}
    def run(self,source,operation):
        mode=source['html_mode']
        with self.guard:
            lock=self.locks.setdefault(mode,threading.Lock())
        with lock:
            count,last_error=self.failures.get(mode,(0,''))
            if count>=self.threshold:
                raise RegionalUnavailable('Skipped after '+str(count)+' consecutive '+mode+' request/parser failures in this run: '+last_error)
            try:
                result=operation()
            except Exception as error:
                self.failures[mode]=(count+1,type(error).__name__+': '+str(error)[:400])
                raise
            self.failures[mode]=(0,'')
            return result

REGISTRY=DATA / 'regional_sources.csv'
ENGINES={
 'RU': [('yandex','Yandex news search','https://yandex.ru/search/?',{'text':'{query} новости'},'yandex',r'')],
 'CN': [('baidu','Baidu news search','https://www.baidu.com/s?',{'tn':'news','word':'{query}'},'baidu_search',r''),
        ('sogou','Sogou news search','https://news.sogou.com/news?',{'query':'{query}'},'sogou',r'')],
 'KR': [('naver','Naver News search','https://search.naver.com/search.naver?',{'where':'news','query':'{query}'},'naver',r'')],
 'VN': [('coccoc','Coc Coc public web search','https://coccoc.com/search?',{'query':'{query} tin tức'},'coccoc',r'')],
 'JP': [('yahoojp','Yahoo Japan News search','https://news.yahoo.co.jp/search?',{'p':'{query}'},'yahoojp',r'')],
 'CZ': [('seznam','Seznam public web search','https://search.seznam.cz/?',{'q':'{query} zprávy'},'seznam',r'')],
}

def additions(config,targets):
    result=[]
    if config.get('regional_publishers',True):
        with REGISTRY.open(encoding='utf-8-sig',newline='') as handle:
            for row in csv.DictReader(handle):
                result.append(dict(source_id=row['source_id'],name=row['name'],url=row['url'],
                    adapter=row['adapter'],kind='news',ranking_type='none',language=row['language'],
                    publisher_country=row['country'],publisher_name=row['name'],target_id=row['target_id'],
                    article_pattern=row['article_pattern'],
                    geo_evidence='publisher_editorial_scope' if row['target_id'] else 'unknown',
                    notes='Local-origin publisher; event location unverified. Discovery: '+row['discovery_url']+'; '+row['notes']))
        branches={'01':'ah','22':'bj','33':'cq','07':'fj','15':'gs','18':'gz','30':'gd','16':'gx',
                  '31':'hi','10':'heb','09':'ha','12':'hb','11':'hn','08':'hlj','04':'js','03':'jx',
                  '05':'jl','19':'ln','20':'nmg','21':'nx','06':'qh','25':'sd','24':'sx','26':'shx',
                  '23':'sh','32':'sc','28':'tj','13':'xj','29':'yn','02':'zj'}
        for code,subdomain in branches.items():
            result.append(dict(source_id='local:cns-province:CN.'+code,name='中新网地方站 / CN.'+code,
                url='https://www.'+subdomain+'.chinanews.com.cn/',adapter='regional_html',kind='news',ranking_type='none',
                language='zh',publisher_country='CN',publisher_name='中新网地方站',target_id='CN.'+code,
                article_pattern=r'chinanews\.com(?:\.cn)?/[^ ]*?\d{4}[/_-]\d{2}[/_-]\d{2}[/_-]',
                geo_evidence='publisher_editorial_scope',
                notes='Provincial portal linked by https://www.chinanews.com.cn/rss/ ; publisher editorial scope only; individual event locations unverified.'))
    if config.get('regional_search',True):
        with (DATA/'query_aliases.csv').open(encoding='utf-8-sig',newline='') as handle:
            aliases={r['target_id']:r['alias'] for r in csv.DictReader(handle)}
        for target in targets:
            for key,name,base,params,mode,pattern in ENGINES.get(target['country_code'],[]):
                country=aliases.get(target['country_code'],target['country_name'])
                region=aliases.get(target['target_id'],target.get('region_name','')) if target['geo_level']=='admin1' else ''
                query=(region+' '+country).strip()
                result.append(dict(source_id='local-search:'+key+':'+target['target_id'],name=name+' / '+target['target_id'],
                    url=base+urlencode({k:v.replace('{query}',query) for k,v in params.items()}),
                    adapter='regional_html',kind='news',ranking_type='none',language=target['language'],
                    target_id=target['target_id'],query=query,html_mode=mode,
                    notes='Public search results; web/news mode as named. Search match only, not verified news or location. Provider may require JavaScript or block access. No challenge bypass.'))
    # Explicit gaps, not a silent substitution of Google/Bing for local engines.
    if config.get('regional_search',True):
        countries={t['country_code'] for t in targets}
        if 'RU' in countries:
            result.append(dict(source_id='local-access:yandex-api',name='Yandex Search API',url='https://yandex.cloud/en/docs/search-api/',adapter='unavailable',kind='news',target_id='RU',ranking_type='none',language='ru',notes='Official API requires Yandex Cloud authentication and billing; public HTML search attempted separately. Yandex News was transferred to Dzen; Dzen feed is a separate candidate.'))
    return result

def article_candidate(url,source_url):
    """Conservative path filter for general web-search results, not a fact check."""
    from urllib.parse import urlsplit
    parsed=urlsplit(url)
    if parsed.hostname==urlsplit(source_url).hostname:
        return False
    path=parsed.path.rstrip('/')
    if not path or re.fullmatch(r'/porady/\d+-[^/]+',path):
        return False
    return bool(re.search(r'\d{4,}|/articles?/|\.s?html?$',path) or re.search(r'/[^/]+(?:-[^/]+){3,}$',path))

class Headlines(HTMLParser):
    def __init__(self,base,mode,pattern=''):
        super().__init__(convert_charrefs=True)
        self.base,self.mode,self.pattern=base,mode,pattern
        self.stack=[]; self.current=None; self.results=[]
    def handle_starttag(self,tag,attrs):
        attrs=dict(attrs)
        if tag in ('area','base','br','col','embed','hr','img','input','link','meta','param','source','track','wbr'):
            return
        self.stack.append((tag,attrs.get('class','')))
        if tag!='a': return
        href=urljoin(self.base,attrs.get('href',''))
        if urlsplit(href).scheme not in ('http','https'): return
        classes=' '.join(c for _,c in self.stack)
        headings=any(t in ('h2','h3') for t,_ in self.stack)
        match=False
        if self.mode=='publisher':
            match=bool(self.pattern and re.search(self.pattern,href))
        elif self.mode=='yahoojp': match=bool(re.search(r'^https://news\.yahoo\.co\.jp/articles/[a-zA-Z0-9]+',href))
        elif self.mode=='naver': match='news_tit' in classes or 'title_link' in classes
        elif self.mode in ('baidu_search','sogou'): match=headings
        elif self.mode=='yandex': match='OrganicTitle-Link' in classes or 'organic__url' in classes
        elif self.mode in ('coccoc','seznam'): match=headings or 'result-title' in classes
        if self.mode in ('yandex','coccoc','seznam'):
            match=match and article_candidate(href,self.base)
        if match: self.current={'url':href,'text':[],'title':attrs.get('title','')}
    def handle_data(self,data):
        if self.current is not None: self.current['text'].append(data)
    def handle_endtag(self,tag):
        if tag=='a' and self.current is not None:
            item=self.current; self.current=None
            title=re.sub(r'\s+',' ',''.join(item['text'])).strip() or item['title']
            if title:
                self.results.append(dict(title=title,url=item['url'],summary='',published_raw=''))
        for i in range(len(self.stack)-1,-1,-1):
            if self.stack[i][0]==tag:
                del self.stack[i:]; break
    def handle_startendtag(self,tag,attrs): pass

def parse_headlines(content,source):
    # Respect declared HTML encoding; don't silently replace non-UTF-8 headlines.
    head=content[:4096].decode('ascii','ignore')
    encoding=re.search(r'charset\s*=\s*[\"\']?([\w-]+)',head,re.I)
    text=content.decode(encoding.group(1) if encoding else 'utf-8',errors='replace')
    parser=Headlines(source['url'],source.get('html_mode','publisher'),source.get('article_pattern',''))
    parser.feed(text)
    if not parser.results:
        raise ValueError('No supported headline elements: blocked/JavaScript/schema change, not a verified empty feed')
    return parser.results

# ---- Public feeds and hot-list adapters ----
"""Public feed and leaderboard adapters. Every source retains its own semantics."""
import html
import json
import re
from urllib.parse import urlencode, quote, urljoin
import xml.etree.ElementTree as ET

FEEDS = [
 ('bbc-world','BBC World','https://feeds.bbci.co.uk/news/world/rss.xml','GB','en'),
 ('bbc-africa','BBC Africa','https://feeds.bbci.co.uk/news/world/africa/rss.xml','GB','en'),
 ('bbc-asia','BBC Asia','https://feeds.bbci.co.uk/news/world/asia/rss.xml','GB','en'),
 ('bbc-latin','BBC Latin America','https://feeds.bbci.co.uk/news/world/latin_america/rss.xml','GB','en'),
 ('bbc-middle-east','BBC Middle East','https://feeds.bbci.co.uk/news/world/middle_east/rss.xml','GB','en'),
 ('aljazeera','Al Jazeera','https://www.aljazeera.com/xml/rss/all.xml','QA','en'),
 ('guardian','The Guardian World','https://www.theguardian.com/world/rss','GB','en'),
 ('npr','NPR World','https://feeds.npr.org/1004/rss.xml','US','en'),
 ('pbs','PBS NewsHour','https://www.pbs.org/newshour/feeds/rss/headlines','US','en'),
 ('dw','DW World','https://rss.dw.com/rdf/rss-en-world','DE','en'),
 ('france24','France 24','https://www.france24.com/en/rss','FR','en'),
 ('rfi-fr','RFI Afrique','https://www.rfi.fr/fr/afrique/rss','FR','fr'),
 ('lemonde','Le Monde International','https://www.lemonde.fr/international/rss_full.xml','FR','fr'),
 ('tagesschau','Tagesschau','https://www.tagesschau.de/xml/rss2/','DE','de'),
 ('elpais','El Pais','https://feeds.elpais.com/mrss-s/pages/ep/site/elpais.com/portada','ES','es'),
 ('rtve','RTVE','https://www.rtve.es/api/noticias.rss','ES','es'),
 ('ansa','ANSA','https://www.ansa.it/sito/notizie/topnews/topnews_rss.xml','IT','it'),
 ('publico','Publico','https://feeds.feedburner.com/PublicoRSS','PT','pt'),
 ('cbc','CBC World','https://www.cbc.ca/webfeed/rss/rss-world','CA','en'),
 ('abc-au','ABC Australia','https://www.abc.net.au/news/feed/51120/rss.xml','AU','en'),
 ('rnz','Radio New Zealand','https://www.rnz.co.nz/rss/world.xml','NZ','en'),
 ('nhk','NHK Japan','https://news.web.nhk/n-data/conf/na/rss/cat0.xml','JP','ja'),
 ('yonhap','Yonhap','https://www.yna.co.kr/rss/news.xml','KR','ko'),
 ('cna','Channel News Asia','https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml','SG','en'),
 ('scmp','South China Morning Post','https://www.scmp.com/rss/91/feed','HK','en'),
 ('taipei','Taipei Times','https://www.taipeitimes.com/xml/index.rss','TW','en'),
 ('hindu','The Hindu','https://www.thehindu.com/news/international/feeder/default.rss','IN','en'),
 ('dawn','Dawn','https://www.dawn.com/feeds/home','PK','en'),
 ('dhaka','Dhaka Tribune','https://www.dhakatribune.com/feed','BD','en'),
 ('jakarta','Jakarta Post','https://www.thejakartapost.com/rss','ID','en'),
 ('bangkok','Bangkok Post','https://www.bangkokpost.com/rss/data/topstories.xml','TH','en'),
 ('vnexpress','VnExpress','https://vnexpress.net/rss/tin-moi-nhat.rss','VN','vi'),
 ('rappler','Rappler','https://www.rappler.com/feed/','PH','en'),
 ('malaymail','Malay Mail','https://www.malaymail.com/feed/rss/malaysia','MY','en'),
 ('news24','News24 South Africa','https://feeds.24.com/articles/news24/TopStories/rss','ZA','en'),
 ('premiumtimes','Premium Times Nigeria','https://www.premiumtimesng.com/feed','NG','en'),
 ('standard-ke','The Standard Kenya','https://www.standardmedia.co.ke/rss/headlines.php','KE','en'),
 ('africanews','Africanews','https://www.africanews.com/feed/rss','CG','en'),
 ('allafrica','AllAfrica','https://allafrica.com/tools/headlines/rdf/latest/headlines.rdf','ZA','en'),
 ('g1','G1 Brazil','https://g1.globo.com/rss/g1/','BR','pt'),
 ('agenciabrasil','Agencia Brasil','https://agenciabrasil.ebc.com.br/rss/ultimasnoticias/feed.xml','BR','pt'),
 ('mercopress','MercoPress','https://en.mercopress.com/rss','UY','en'),
 ('buenosaires','Buenos Aires Times','https://www.batimes.com.ar/feed','AR','en'),
 ('biobio','BioBio Chile','https://www.biobiochile.cl/feed','CL','es'),
 ('eltiempo','El Tiempo Colombia','https://www.eltiempo.com/rss/mundo.xml','CO','es'),
 ('anadolu','Anadolu','https://www.aa.com.tr/en/rss/default?cat=world','TR','en'),
 ('timesisrael','Times of Israel','https://www.timesofisrael.com/feed/','IL','en'),
 ('arabnews','Arab News','https://www.arabnews.com/rss.xml','SA','en'),
 ('un-news','UN News','https://news.un.org/feed/subscribe/en/news/all/rss.xml','','en'),
 ('reliefweb','ReliefWeb','https://reliefweb.int/updates/rss.xml','','en'),
 ('xinhua','Xinhua World','http://www.news.cn/world/news_world.xml','CN','zh'),
 ('people','People Daily','http://www.people.com.cn/rss/world.xml','CN','zh'),
 ('chinadaily','China Daily','https://www.chinadaily.com.cn/rss/world_rss.xml','CN','en'),
]
DAILYHOT = {
 'weibo': 'Weibo hot search', 'zhihu': 'Zhihu hot', 'baidu': 'Baidu hot search',
 'douyin': 'Douyin hotspots', 'kuaishou': 'Kuaishou hotspots', 'bilibili': 'Bilibili popular',
 'tieba': 'Baidu Tieba hot discussion', 'thepaper': 'The Paper hot news', 'toutiao': 'Toutiao hot news',
 'qq-news': 'Tencent News hot', 'sina-news': 'Sina News hot', 'netease-news': 'NetEase News hot',
 '36kr': '36Kr hot', 'huxiu': 'Huxiu 24 hours', 'ithome': 'IT Home hot',
 'sspai': 'SSPAI hot', 'guokr': 'Guokr popular', 'hupu': 'Hupu hot', 'douban-group': 'Douban selected discussion',
 'v2ex': 'V2EX hot topics', 'juejin': 'Juejin hot', 'csdn': 'CSDN rankings', 'coolapk': 'Coolapk hot',
 'acfun': 'AcFun rankings', 'jianshu': 'Jianshu recommended', 'zhihu-daily': 'Zhihu Daily recommended',
}

def source(sid, name, url, adapter='rss', kind='news', **kwargs):
    return dict(source_id=sid, name=name, url=url, adapter=adapter, kind=kind,
                ranking_type='none' if kind == 'news' else 'provider_order', **kwargs)


# ---- 源分级：数字越小越先抓 ----
# 0 谷歌新闻（gnews / curated 均为 Google News RSS 搜索）
# 1 大型新闻机构（首选媒体清单）
# 2 其它检索类（Bing News）
# 3 地方/省州媒体（regional_sources.csv、中新网地方站）
# 4 聚合与事件库（GDELT、GitHub 聚合新闻）
# 5 热榜（微博/知乎/DailyHot/60s/Reddit/HN 等）
# 6 趋势（Google Trends、YouTube）
# 9 无公开访问方式（仅登记缺口）
TIER_NAMES = {0: 'google_news', 1: 'major_media', 2: 'search_other', 3: 'regional_media',
              4: 'aggregator', 5: 'leaderboard', 6: 'trends', 9: 'unavailable'}
MAJOR_MEDIA_IDS = {f[0] for f in FEEDS}
MAJOR_MEDIA_KEYWORDS = ('reuters', 'associated press', ' afp', 'cnn', 'new york times',
                        'washington post', 'wall street journal', 'bloomberg', 'financial times',
                        'nikkei', 'bbc', 'guardian', 'al jazeera', 'npr', 'pbs', 'dw ', 'france 24',
                        'scmp', 'south china morning post', 'nhk', 'yonhap', 'channel news asia',
                        'xinhua', 'people daily', 'china daily', 'anadolu', 'ansa', 'le monde',
                        'tagesschau', 'el pais')


def source_tier(s):
    """返回 (优先级, 分级名)。分级只决定抓取顺序，不改变筛选结果。"""
    sid = s.get('source_id', '')
    name = str(s.get('name', '')).casefold()
    if s.get('adapter') == 'unavailable':
        return 9, 'unavailable'
    if sid.startswith(('gnews:', 'curated:')):
        return 0, 'google_news'
    if sid in MAJOR_MEDIA_IDS or any(k in name for k in MAJOR_MEDIA_KEYWORDS):
        return 1, 'major_media'
    if sid.startswith('bingnews:'):
        return 2, 'search_other'
    if sid.startswith(('local:', 'local-search:', 'local-access:')):
        return 3, 'regional_media'
    if sid.startswith(('gdelt:', 'githubnews:')):
        return 4, 'aggregator'
    if sid.startswith(('gtrends:', 'youtube:')):
        return 6, 'trends'
    if s.get('kind') == 'leaderboard':
        return 5, 'leaderboard'
    return 3, 'regional_media'


def resolve_target_id(targets, country_code, keyword):
    """把精选省州搜索词映射到 GeoNames admin1 目标；映射到不到时返回空串。

    内嵌目录的 CN 目标 query 同时含英文名与中文别名，因此中文关键词也能命中。
    """
    needle = str(keyword or '').strip().casefold()
    if not needle:
        return ''
    for target in targets:
        if target.get('country_code') != country_code or target.get('geo_level') != 'admin1':
            continue
        haystack = (str(target.get('region_name','')) + ' ' + str(target.get('query',''))).casefold()
        if needle in haystack:
            return target['target_id']
    return ''

def build_sources(config, targets):
    sources = []
    if config.get('news_enabled', True):
        if config.get('direct_feeds', True):
            for sid, name, url, country, language in FEEDS:
                sources.append(source(sid, name, url, publisher_country=country, language=language,
                                      notes='Publisher location is not event location; international feed.'))
        sources.extend(additions(config, targets))
        if config.get('google_news', True):
            for t in targets:
                # Search works beyond the limited country-edition inventory. Always record the edition separately.
                query = t['query'] + ' when:' + config.get('lookback', '1d')
                params = urlencode(dict(q=query, hl=t['language'], gl=t['edition_country'], ceid=t['edition_country'] + ':' + t['language'].split('-')[0]))
                sources.append(source('gnews:' + t['target_id'], 'Google News search / ' + t['target_id'],
                                      'https://news.google.com/rss/search?' + params,
                                      target_id=t['target_id'], language=t['language'],
                                      query=query, edition_country=t['edition_country'],
                                      notes='Query match only; event location unverified; Google redirect URL retained.'))
        if config.get('bing_news', True):
            for t in targets:
                params = urlencode(dict(q=t['query'], format='rss', setlang=t['language']))
                sources.append(source('bingnews:' + t['target_id'], 'Bing News search / ' + t['target_id'],
                                      'https://www.bing.com/news/search?' + params,
                                      target_id=t['target_id'], language=t['language'], query=t['query'],
                                      notes='Independent query-based retrieval; event location unverified. Feed may contain older stories; check published_utc.'))
    if config.get('trends_enabled', True):
        if config.get('google_trends', True):
            for t in targets:
                if t['geo_level'] != 'country':
                    continue
                s = source('gtrends:' + t['country_code'], 'Google Trends / ' + t['country_code'],
                           'https://trends.google.com/trending/rss?' + urlencode({'geo': t['country_code']}),
                           'google_trends', 'leaderboard', audience_country=t['country_code'],
                           notes='Trending search queries, not a news popularity ranking; unsupported geos may fail.')
                s['ranking_type'] = 'trending_feed_order'
                sources.append(s)
        direct = [
            ('weibo-direct', 'Weibo hot search (direct)', 'https://weibo.com/ajax/side/hotSearch', 'weibo'),
            ('douyin-direct', 'Douyin hotspots (direct)', 'https://www.douyin.com/aweme/v1/web/hot/search/list/', 'douyin'),
            ('toutiao-direct', 'Toutiao hot board (direct)', 'https://www.toutiao.com/hot-event/hot-board/?origin=toutiao_pc', 'toutiao'),
            ('bilibili-direct', 'Bilibili all popular (direct)', 'https://api.bilibili.com/x/web-interface/popular?ps=50&pn=1', 'bilibili'),
            ('zhihu-direct', 'Zhihu hot (direct)', 'https://www.zhihu.com/api/v3/feed/topstory/hot-lists/total?limit=50&desktop=true', 'zhihu'),
            ('baidu-direct', 'Baidu hot search (direct)', 'https://top.baidu.com/board?tab=realtime', 'baidu'),
        ]
        for sid, name, url, adapter in direct:
            sources.append(source(sid, name, url, adapter, 'leaderboard', audience_country='CN', notes='Public web endpoint; access and schema may change.'))
        base = config.get('dailyhot_base', 'https://api-hot.imsyy.top')
        if base:
            for route, name in DAILYHOT.items():
                sources.append(source('dailyhot:' + route, name + ' (DailyHotApi)', base.rstrip('/') + '/' + route,
                                      'dailyhot', 'leaderboard', audience_country='CN',
                                      notes='Third-party DailyHotApi; may be cached; updateTime preserved. Some boards are editorial recommendations.'))
        sixty_base = config.get('sixty_base', 'https://60s.viki.moe')
        if sixty_base:
            boards = {'weibo':'Weibo hot search', 'zhihu':'Zhihu hot', 'douyin':'Douyin hotspots',
                      'toutiao':'Toutiao hot', 'bili':'Bilibili popular', 'baidu/hot':'Baidu hot search',
                      'baidu/tieba':'Tieba hot', 'rednote':'Xiaohongshu hotspots', 'quark':'Quark hot search',
                      'dongchedi':'Dongchedi hot', 'it-news/rank':'IT news rankings'}
            for route,name in boards.items():
                sources.append(source('sixty:' + route,name + ' (60s API)',sixty_base.rstrip('/') + '/v2/' + route,
                                      'sixty','leaderboard',audience_country='CN',
                                      notes='Third-party vikiboss/60s aggregation. Cached freshness unknown unless provider exposes an update. A configured route is not proof of availability.'))
        for board in config.get('reddit_boards', ['worldnews','news','popular','technology']):
            sources.append(source('reddit:' + board, 'Reddit r/' + board + ' hot', 'https://www.reddit.com/r/' + quote(board, safe='') + '/hot.json?limit=50&raw_json=1', 'reddit', 'leaderboard', notes='Subreddit hot order, global audience; sticky posts marked.'))
        sources.append(source('hackernews', 'Hacker News front page', 'https://hn.algolia.com/api/v1/search?tags=front_page&hitsPerPage=50', 'hn', 'leaderboard', notes='Algolia front_page result order; points preserved, not global news.'))
        if config.get('newsnow_base'):
            for channel in config.get('newsnow_channels', ['weibo', 'zhihu', 'douyin', 'toutiao', 'thepaper', 'baidu']):
                sources.append(source('newsnow:' + channel, 'NewsNow / ' + channel, config['newsnow_base'].rstrip('/') + '/api/s?id=' + quote(channel), 'newsnow', 'leaderboard', notes='Configured NewsNow instance; cached aggregation.'))
        if config.get('rsshub_base'):
            for route in config.get('rsshub_routes', []):
                s = source('rsshub:' + route, 'RSSHub / ' + route, config['rsshub_base'].rstrip('/') + '/' + route.lstrip('/'), 'rss', 'leaderboard', notes='Configured RSSHub route; feed order only.')
                s['ranking_type'] = 'feed_order'
                sources.append(s)
        for name, note in {
            'X':'Official X API credentials and access tier required; no public universal trends feed configured.',
            'Facebook':'No public universal hot-event leaderboard; authorized API integration required.',
            'Instagram':'No public universal hot-event leaderboard; authorized API integration required.',
            'TikTok':'No stable unauthenticated worldwide hot-event feed configured; regional authorized provider needed.',
            'Xiaohongshu':'No direct official public hot-search integration. The separate 60s/rednote third-party route is attempted when enabled; its own status determines availability.',
            'Threads':'No public universal hot-event leaderboard configured.',
            'YouTube':'Regional mostPopular video chart requires YOUTUBE_API_KEY; video popularity is not news popularity.',
        }.items():
            if name == 'YouTube' and config.get('youtube_api_key'):
                for country in sorted({t['country_code'] for t in targets if t['geo_level'] == 'country'}):
                    sources.append(source('youtube:' + country, 'YouTube mostPopular / ' + country, 'https://www.googleapis.com/youtube/v3/videos?' + urlencode(dict(part='snippet,statistics', chart='mostPopular', regionCode=country, maxResults=50)), 'youtube', 'leaderboard', audience_country=country, notes='Most popular video chart, not news-only. API key supplied only at request time.'))
            else:
                sources.append(source('access:' + name.lower(), name, '', 'unavailable', 'leaderboard', notes=note))
    # ---- 合并自 global_news_crawler：精选省 / 州 / 地区级搜索源 ----
    if config.get('curated_subdivisions', True):
        for prov, keyword, country_cn, hl, gl, ceid, language in CURATED_SUBDIVISIONS:
            iso = CURATED_ISO.get(country_cn, '')
            region_cn = CURATED_REGION.get(country_cn, '')
            if country_cn in ('中国香港', '中国澳门', '中国台湾'):
                tid = {'中国香港':'HK', '中国澳门':'MO', '中国台湾':'TW'}[country_cn]
            else:
                tid = resolve_target_id(targets, iso, keyword)
            lookback = config.get('lookback', '1d')
            query_text = f'{keyword} when:{lookback}'
            feed_url = ('https://news.google.com/rss/search?q=' +
                        quote(query_text, safe='') +
                        '&hl=' + hl + '&gl=' + gl + '&ceid=' + ceid)
            sources.append(source(
                'curated:' + (iso or 'xx') + ':' + prov,
                f'地方新闻 · {country_cn} · {prov}', feed_url, 'rss', 'news',
                publisher_country=iso, publisher_name=f'地方新闻 · {country_cn}',
                language=language, target_id=tid, query=query_text,
                edition_country=gl, province_name=prov,
                region_display=region_cn,
                notes='精选次国家粒度 Google News 搜索（来自 global_news_crawler）；'
                      '仅为查询命中，不代表事件已核实发生地。'))

    # ---- 合并自 global_news_crawler：GitHub 聚合新闻（无需 API Key） ----
    if config.get('github_news', True):
        for code, country_cn, iso in GITHUB_NEWS_COUNTRIES:
            sources.append(source(
                'githubnews:' + code, f'GitHub 全球新闻 · {country_cn}',
                f'{GITHUB_NEWS_BASE}/{code}/all.json', 'json', 'news',
                publisher_country=iso, language='en', items_path='articles',
                fields={'title':'title', 'url':'url', 'summary':'description',
                        'published_raw':'publishedAt', 'publisher':'author'},
                notes='社区 GitHub 新闻聚合，非一手媒体；条目由原发布方自行标注。'))

    # ---- 合并自 global_news_crawler：GDELT 多语言全球事件库 ----
    if config.get('gdelt_enabled', True):
        for language_code, label in GDELT_LANGUAGES:
            params = urlencode(dict(query=f'sourcelang:{language_code}', mode='artlist',
                                    format='json', timespan='12h', maxrecords=100,
                                    sort='datedesc'))
            sources.append(source(
                'gdelt:' + language_code, f'GDELT · {label}',
                'https://api.gdeltproject.org/api/v2/doc/doc?' + params,
                'gdelt', 'news', language=label,
                notes='GDELT DOC API 多语言全球事件记录；部分网络环境不可达，失败会单独记录。'))

    sources.extend(config.get('extra_sources', []))

    # 去重：两套清单合并后按 source_id 与规范化 URL 各去重一次
    ids = [s['source_id'] for s in sources]
    if len(ids) != len(set(ids)):
        raise ValueError('Duplicate source_id in source configuration')
    seen_endpoints = {}
    unique_sources = []
    for s in sources:
        endpoint = canonical_url(s.get('url', '')) if s.get('url') else ''
        if endpoint:
            if endpoint in seen_endpoints:
                continue
            seen_endpoints[endpoint] = s['source_id']
        unique_sources.append(s)
    return unique_sources

def clean(value):
    return re.sub(r'\s+', ' ', html.unescape(re.sub('<[^>]+>', ' ', str(value or '')))).strip()

def local(tag):
    return tag.rsplit('}', 1)[-1]

def childtext(node, names):
    for child in node:
        if local(child.tag) in names:
            return ''.join(child.itertext()).strip()
    return ''

def parse_rss(content, base_url=''):
    if b'<!DOCTYPE' in content.upper() or b'<!ENTITY' in content.upper():
        raise ValueError('DTD/entity XML rejected')
    root = ET.fromstring(content)
    if local(root.tag).lower() not in ('rss', 'feed', 'rdf'):
        raise ValueError('Response is not RSS/Atom/RDF')
    entries = [e for e in root.iter() if local(e.tag) in ('item', 'entry')]
    results = []
    for entry in entries:
        title = clean(childtext(entry, {'title'}))
        link = childtext(entry, {'link'})
        if not link:
            for e in entry:
                if local(e.tag) == 'link' and e.attrib.get('rel', 'alternate') == 'alternate':
                    link = e.attrib.get('href', '')
                    break
        # Some RDF feeds expose only an rdf:about identifier.
        link = link or next((v for k, v in entry.attrib.items() if local(k) == 'about'), '')
        if not title:
            continue
        results.append(dict(title=title, url=urljoin(base_url, link) if link else '',
                            published_raw=childtext(entry, {'pubDate','published','date','updated'}),
                            publisher=childtext(entry, {'source','creator','author'}),
                            summary=clean(childtext(entry, {'description','summary','encoded','content'})),
                            metric_raw=childtext(entry, {'approx_traffic'})))
    if entries and not results:
        raise ValueError('Feed items contain no titles')
    return results

def gateway_rows(payload, source_def):
    """把 rss2json / feed2json 的 JSON 条目转成 parse_rss 统一的 row 形状。"""
    rows = []
    if not isinstance(payload, dict):
        return rows
    items = payload.get('items')
    if not isinstance(items, list):
        return rows
    for raw in items:
        if not isinstance(raw, dict):
            continue
        title = clean(raw.get('title') or raw.get('title_text') or '')
        if not title:
            continue
        url = str(raw.get('link') or raw.get('url') or raw.get('guid') or '').strip()
        published_raw = (raw.get('pubDate') or raw.get('pubdate') or
                         raw.get('date_published') or raw.get('date_modified') or
                         raw.get('published') or raw.get('updated') or '')
        description = (raw.get('description') or raw.get('content_html') or
                       raw.get('content_text') or raw.get('content') or '')
        author = raw.get('author') or raw.get('creator') or ''
        if isinstance(author, dict):
            author = author.get('name', '')
        rows.append(dict(title=title, url=url,
                         published_raw=str(published_raw),
                         publisher=clean(author),
                         summary=clean(description), metric_raw=''))
    return rows


def fetch_feed_rows(s, fetch, headers=None):
    """RSS 抓取：直连优先，不可达时按序降级到公共网关（合并自 global_news_crawler）。

    返回 (rows, channel)。网关失败的主机由 Fetcher 自己做熔断，不会无限重试。
    若网关明确回复"当日新 feed 配额用尽"，本轮直接停用该网关，避免每个源都白等一次。
    """
    cfg = getattr(fetch, 'config', {}) or {}
    errors = []
    gateways = cfg.get('rss_gateways', RSS_GATEWAYS) if cfg.get('rss_gateways_enabled', True) else []
    dead = getattr(fetch, 'gateway_exhausted', None)
    if dead is None:
        dead = set()
        fetch.gateway_exhausted = dead
    if cfg.get('direct_ok', True) or not gateways:
        try:
            content = fetch(s['url'], headers=headers or {})
            rows = parse_rss(content, s['url'])
            if rows:
                return rows, 'direct'
            errors.append('direct: empty feed')
        except SourceTimeout:
            raise
        except Exception as exc:
            errors.append('direct: ' + type(exc).__name__ + ': ' + str(exc)[:120])
    for name, template in gateways:
        if name in dead:
            errors.append(name + ': disabled for this run (daily new-feed quota exhausted)')
            continue
        try:
            target = template.format(url=quote(s['url'], safe=''))
            raw = fetch(target, headers={'Accept': 'application/json, application/xml, text/xml', '_timeout': 20})
            try:
                rows = gateway_rows(json.loads(raw), s)
            except Exception:
                # allorigins 这类透传网关返回原始 XML，而不是 JSON
                rows = parse_rss(raw, s['url'])
            if rows:
                return rows, name
            errors.append(name + ': empty items')
        except SourceTimeout:
            raise
        except HTTPError as exc:
            detail = ''
            try:
                detail = exc.read().decode('utf-8', 'replace')[:200]
            except Exception:
                pass
            if exc.code == 429 and ('limit' in detail.lower() or 'new feed' in detail.lower()):
                dead.add(name)
                errors.append(name + ': daily new-feed quota exhausted, disabled for this run')
            else:
                errors.append(name + ': HTTPError: HTTP Error %d' % exc.code)
        except Exception as exc:
            errors.append(name + ': ' + type(exc).__name__ + ': ' + str(exc)[:120])
    raise ValueError(' | '.join(errors[:4]) or 'no feed channel returned data')


def require_list(value, label):
    if not isinstance(value, list):
        raise ValueError('Unexpected schema: ' + label + ' must be an array')
    return value

def collect(s, fetch):
    adapter = s['adapter']
    if adapter == 'unavailable':
        raise NotImplementedError(s['notes'])
    headers = {'Referer': s['url']}
    if adapter in ('rss', 'google_trends'):
        rows, channel = fetch_feed_rows(s, fetch, headers)
        s['_fetch_channel'] = channel
        if adapter == 'google_trends' and channel == 'direct':
            try:
                root = ET.fromstring(fetch(s['url'], headers=headers))
                entries = [e for e in root.iter() if local(e.tag)=='item']
                for row,entry in zip(rows,entries):
                    row['url'] = 'https://trends.google.com/trends/explore?' + urlencode(dict(geo=s.get('audience_country',''),q=row['title']))
                    related = []
                    for node in entry:
                        if local(node.tag)=='news_item':
                            title = childtext(node,{'news_item_title'})
                            url = childtext(node,{'news_item_url'})
                            publisher = childtext(node,{'news_item_source'})
                            related.append(clean(title) + ' [' + publisher + '] ' + url)
                    row['summary'] = ' | '.join(related)
            except Exception:
                pass
        for i, row in enumerate(rows, 1):
            if s['kind'] == 'leaderboard':
                row['rank'] = i
        return rows
    content = fetch(s['url'], headers=headers)
    if adapter == 'regional_html':
        return parse_headlines(content,s)
    if adapter == 'baidu':
        text = content.decode('utf-8-sig')
        match = re.search(r'<!--s-data:(.*?)-->', text, re.S)
        if not match:
            raise ValueError('Baidu embedded s-data absent')
        data = json.loads(match.group(1))
        items = data['data']['cards'][0]['content']
        return [dict(title=r.get('word') or r.get('query'), url=r.get('url') or r.get('rawUrl'), metric_raw=r.get('hotScore'), rank=i) for i,r in enumerate(require_list(items,'baidu content'),1)]
    data = json.loads(content)
    rows = []
    updated = ''
    if adapter == 'dailyhot':
        if data.get('code') != 200:
            raise ValueError('DailyHotApi unsuccessful code: ' + str(data.get('code')))
        items = require_list(data.get('data'), 'dailyhot data')
        updated = data.get('updateTime') or data.get('update_time') or ''
        for i,r in enumerate(items,1):
            rows.append(dict(title=r.get('title') or r.get('name'), url=r.get('url') or r.get('mobileUrl'), rank=i, metric_raw=r.get('hot') if r.get('hot') is not None else r.get('hotValue'), summary=r.get('desc'), source_updated_raw=str(updated)))
    elif adapter == 'sixty':
        if data.get('code') != 200:
            raise ValueError('60s API unsuccessful code: ' + str(data.get('code')))
        items = data.get('data')
        updated = ''
        if isinstance(items,dict):
            updated = items.get('updated_at') or items.get('update_time') or ''
            items = items.get('list') if 'list' in items else items.get('items')
        items = require_list(items,'60s data')
        for i,r in enumerate(items,1):
            metric = r.get('hot_value')
            if metric is None:
                metric = r.get('hot_value_desc') or r.get('hot') or r.get('view_count') or ''
            rows.append(dict(title=r.get('title') or r.get('word'),url=r.get('link') or r.get('url'),
                             rank=i,metric_raw=metric,summary=r.get('detail') or r.get('description'),
                             published_raw=r.get('created_at'),source_updated_raw=updated))
    elif adapter == 'newsnow':
        items = require_list(data.get('items'), 'newsnow items')
        rows = []
        for i, r in enumerate(items, 1):
            extra = r.get('extra') if isinstance(r.get('extra'), dict) else {}
            metric = (extra.get('icon') or extra.get('badge') or
                      extra.get('info') or extra.get('hover') or '')
            if not metric and r.get('extra') is not None:
                metric = str(r.get('extra'))[:300]
            rows.append(dict(title=r.get('title'),
                             url=r.get('url') or r.get('mobileUrl'),
                             rank=i, metric_raw=metric,
                             summary=clean(extra.get('info') or extra.get('hover') or ''),
                             source_updated_raw=str(data.get('updatedTime', ''))))
    elif adapter == 'weibo':
        items = require_list(data.get('data',{}).get('realtime'), 'weibo realtime')
        rows = [dict(title=r.get('word'), url='https://s.weibo.com/weibo?q=' + quote(r.get('word','')), rank=r.get('rank',i-1)+1, metric_raw=r.get('num'), summary='advertisement' if r.get('is_ad') else '') for i,r in enumerate(items,1)]
    elif adapter == 'douyin':
        items = require_list(data.get('data',{}).get('word_list'), 'douyin word_list')
        rows = [dict(title=r.get('word'),url='https://www.douyin.com/hot/' + str(r['sentence_id']) if r.get('sentence_id') else 'https://www.douyin.com/search/' + quote(r.get('word','')), rank=r.get('position',i),metric_raw=r.get('hot_value')) for i,r in enumerate(items,1)]
    elif adapter == 'toutiao':
        items = require_list(data.get('data'), 'toutiao data')
        rows = [dict(title=r.get('Title'),url=r.get('Url'),rank=i,metric_raw=r.get('HotValue')) for i,r in enumerate(items,1)]
    elif adapter == 'bilibili':
        if data.get('code') != 0:
            raise ValueError('Bilibili API code ' + str(data.get('code')))
        items = require_list(data.get('data',{}).get('list'), 'bilibili list')
        rows = [dict(title=r.get('title'),url=r.get('short_link_v2') or 'https://www.bilibili.com/video/' + r['bvid'],rank=i,metric_raw=r.get('stat',{}).get('view'),summary=r.get('desc'),published_raw=r.get('pubdate')) for i,r in enumerate(items,1)]
    elif adapter == 'zhihu':
        items = require_list(data.get('data'), 'zhihu data')
        for i,r in enumerate(items,1):
            t = r.get('target',{})
            rows.append(dict(title=t.get('title'),url='https://www.zhihu.com/question/' + str(t.get('id','')),rank=i,metric_raw=r.get('detail_text'),summary=t.get('excerpt'),published_raw=t.get('created')))
    elif adapter == 'reddit':
        items = require_list(data.get('data',{}).get('children'), 'reddit children')
        for i,r in enumerate(items,1):
            t = r['data']
            rows.append(dict(title=t.get('title'),url='https://www.reddit.com' + t.get('permalink',''),rank=i,metric_raw=t.get('score'),summary='sticky=' + str(t.get('stickied',False)),published_raw=t.get('created_utc')))
    elif adapter == 'hn':
        items = require_list(data.get('hits'), 'hn hits')
        rows = [dict(title=r.get('title'),url=r.get('url') or 'https://news.ycombinator.com/item?id=' + str(r['objectID']),rank=i,metric_raw=r.get('points'),published_raw=r.get('created_at'),publisher=r.get('author')) for i,r in enumerate(items,1)]
    elif adapter == 'youtube':
        items = require_list(data.get('items'), 'youtube items')
        rows = [dict(title=r['snippet']['title'],url='https://www.youtube.com/watch?v=' + r['id'],rank=i,metric_raw=r.get('statistics',{}).get('viewCount'),published_raw=r['snippet'].get('publishedAt'),publisher=r['snippet'].get('channelTitle')) for i,r in enumerate(items,1)]
    elif adapter == 'gdelt':
        if not isinstance(data, dict):
            raise ValueError('GDELT response is not a JSON object')
        if data.get('articles') is None:
            raise ValueError('GDELT response lacks articles: ' +
                             str(data.get('status') or data.get('message') or '')[:120])
        items = require_list(data.get('articles'), 'gdelt articles')
        rows = []
        for i, r in enumerate(items, 1):
            rows.append(dict(title=r.get('title'), url=r.get('url'), rank=i,
                             publisher=r.get('domain') or '',
                             published_raw=r.get('seendate') or '',
                             summary='', metric_raw=''))
    elif adapter == 'json':
        items = data
        for part in s.get('items_path','').split('.'):
            if part:
                items = items[int(part)] if isinstance(items,list) else items[part]
        mapping = s.get('fields', {'title':'title','url':'url'})
        for i,r in enumerate(require_list(items,'custom items'),1):
            row = {key:r.get(value) for key,value in mapping.items()}
            if s['kind'] == 'leaderboard':
                row.setdefault('rank',i)
            rows.append(row)
    else:
        raise ValueError('Unknown adapter ' + adapter)
    if any(not clean(row.get('title')) for row in rows):
        raise ValueError('Item without title: schema changed')
    return rows

# ---- Collection, normalization and CLI ----
"""Run once, collect public news and charts, write UTF-8 JSON. No scheduler."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode
from urllib.request import Request, urlopen
import uuid


# =====================================================================
# 合并自 global_news_crawler 的配置与清单
# =====================================================================
# 公共 RSS 网关：直连不可达时按序降级。两个网关互补（rss2json 对缓存源快，
# feed2json 可转换新源）。可用 config 的 rss_gateways 覆盖。
RSS_GATEWAYS = [
    ('rss2json', 'https://api.rss2json.com/v1/api.json?rss_url={url}&count=30'),
    ('feed2json', 'https://feed2json.org/convert?url={url}'),
    ('allorigins', 'https://api.allorigins.win/raw?url={url}'),
]

GITHUB_NEWS_BASE = 'https://raw.githubusercontent.com/pranav256/news-api/main'
GITHUB_NEWS_COUNTRIES = [
    ('us', '美国', 'US'), ('in', '印度', 'IN'), ('gb', '英国', 'GB'),
    ('ca', '加拿大', 'CA'), ('au', '澳大利亚', 'AU'),
]

GDELT_LANGUAGES = [
    ('english', '英语'), ('chinese', '中文'), ('spanish', '西班牙语'),
    ('arabic', '阿拉伯语'), ('french', '法语'), ('japanese', '日语'),
    ('russian', '俄语'), ('portuguese', '葡萄牙语'), ('german', '德语'),
    ('korean', '韩语'), ('hindi', '印地语'),
]

NEWSNOW_DEFAULT_CHANNELS = [
    'weibo', 'toutiao', 'baidu', 'zhihu', 'douyin', 'bilibili', 'tieba',
    'thepaper', 'ithome', 'juejin', 'sspai', 'v2ex', 'hupu',
    'wallstreetcn', 'cls', 'xueqiu', 'ifeng', 'github',
]

CURATED_ISO = {
    '中国':'CN', '中国香港':'HK', '中国澳门':'MO', '中国台湾':'TW',
    '美国':'US', '加拿大':'CA', '墨西哥':'MX', '印度':'IN', '日本':'JP',
    '韩国':'KR', '印度尼西亚':'ID', '德国':'DE', '法国':'FR', '俄罗斯':'RU',
    '巴西':'BR', '阿根廷':'AR', '澳大利亚':'AU', '南非':'ZA',
    '尼日利亚':'NG', '埃及':'EG',
}
CURATED_REGION = {
    '中国':'亚洲', '中国香港':'亚洲', '中国澳门':'亚洲', '中国台湾':'亚洲',
    '美国':'北美洲', '加拿大':'北美洲', '墨西哥':'北美洲',
    '印度':'亚洲', '日本':'亚洲', '韩国':'亚洲', '印度尼西亚':'亚洲',
    '德国':'欧洲', '法国':'欧洲', '俄罗斯':'欧洲',
    '巴西':'南美洲', '阿根廷':'南美洲', '澳大利亚':'大洋洲',
    '南非':'非洲', '尼日利亚':'非洲', '埃及':'非洲',
}

# 精选省 / 州 / 地区：(显示名, 搜索词, 国家中文名, hl, gl, ceid, 语言)
CURATED_SUBDIVISIONS = [
    # 中国 34 个省级行政区（含港澳台，按中国领土正确表述）
    ("北京", "北京", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("天津", "天津", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("河北", "河北", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("山西", "山西", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("内蒙古", "内蒙古", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("辽宁", "辽宁", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("吉林", "吉林", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("黑龙江", "黑龙江", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("上海", "上海", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("江苏", "江苏", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("浙江", "浙江", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("安徽", "安徽", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("福建", "福建", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("江西", "江西", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("山东", "山东", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("河南", "河南", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("湖北", "湖北", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("湖南", "湖南", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("广东", "广东", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("广西", "广西", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("海南", "海南", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("重庆", "重庆", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("四川", "四川", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("贵州", "贵州", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("云南", "云南", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("西藏", "西藏", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("陕西", "陕西", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("甘肃", "甘肃", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("青海", "青海", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("宁夏", "宁夏", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("新疆", "新疆", "中国", "zh-CN", "CN", "CN:zh-Hans", "中文"),
    ("中国香港", "香港", "中国香港", "zh-HK", "HK", "HK:zh-Hant", "繁体中文"),
    ("中国澳门", "澳门", "中国澳门", "zh-CN", "MO", "MO:zh-Hans", "中文"),
    ("中国台湾", "台湾", "中国台湾", "zh-TW", "TW", "TW:zh-Hant", "繁体中文"),
    # 美国主要州
    ("加利福尼亚州", "California", "美国", "en-US", "US", "US:en", "英语"),
    ("纽约州", "New York state", "美国", "en-US", "US", "US:en", "英语"),
    ("得克萨斯州", "Texas", "美国", "en-US", "US", "US:en", "英语"),
    ("佛罗里达州", "Florida", "美国", "en-US", "US", "US:en", "英语"),
    ("华盛顿州", "Washington state", "美国", "en-US", "US", "US:en", "英语"),
    ("伊利诺伊州", "Illinois", "美国", "en-US", "US", "US:en", "英语"),
    ("马萨诸塞州", "Massachusetts", "美国", "en-US", "US", "US:en", "英语"),
    ("佐治亚州", "Georgia state", "美国", "en-US", "US", "US:en", "英语"),
    ("新泽西州", "New Jersey", "美国", "en-US", "US", "US:en", "英语"),
    ("亚利桑那州", "Arizona", "美国", "en-US", "US", "US:en", "英语"),
    ("密歇根州", "Michigan", "美国", "en-US", "US", "US:en", "英语"),
    ("俄亥俄州", "Ohio", "美国", "en-US", "US", "US:en", "英语"),
    ("北卡罗来纳州", "North Carolina", "美国", "en-US", "US", "US:en", "英语"),
    ("宾夕法尼亚州", "Pennsylvania", "美国", "en-US", "US", "US:en", "英语"),
    ("内华达州", "Nevada", "美国", "en-US", "US", "US:en", "英语"),
    # 印度主要邦
    ("马哈拉施特拉邦", "Maharashtra", "印度", "en-IN", "IN", "IN:en", "英语"),
    ("北方邦", "Uttar Pradesh", "印度", "en-IN", "IN", "IN:en", "英语"),
    ("卡纳塔克邦", "Karnataka", "印度", "en-IN", "IN", "IN:en", "英语"),
    ("泰米尔纳德邦", "Tamil Nadu", "印度", "en-IN", "IN", "IN:en", "英语"),
    ("西孟加拉邦", "West Bengal", "印度", "en-IN", "IN", "IN:en", "英语"),
    ("古吉拉特邦", "Gujarat", "印度", "en-IN", "IN", "IN:en", "英语"),
    # 德国联邦州
    ("巴伐利亚州", "Bayern", "德国", "de", "DE", "DE:de", "德语"),
    ("北莱茵-威斯特法伦州", "Nordrhein-Westfalen", "德国", "de", "DE", "DE:de", "德语"),
    ("柏林", "Berlin", "德国", "de", "DE", "DE:de", "德语"),
    ("汉堡", "Hamburg", "德国", "de", "DE", "DE:de", "德语"),
    # 巴西主要州
    ("圣保罗州", "Sao Paulo", "巴西", "pt-BR", "BR", "BR:pt-BR", "葡萄牙语"),
    ("里约热内卢州", "Rio de Janeiro", "巴西", "pt-BR", "BR", "BR:pt-BR", "葡萄牙语"),
    ("米纳斯吉拉斯州", "Minas Gerais", "巴西", "pt-BR", "BR", "BR:pt-BR", "葡萄牙语"),
    # 加拿大主要省
    ("安大略省", "Ontario", "加拿大", "en-CA", "CA", "CA:en", "英语"),
    ("不列颠哥伦比亚省", "British Columbia", "加拿大", "en-CA", "CA", "CA:en", "英语"),
    ("魁北克省", "Quebec", "加拿大", "fr", "CA", "CA:fr", "法语"),
    ("阿尔伯塔省", "Alberta", "加拿大", "en-CA", "CA", "CA:en", "英语"),
    # 澳大利亚主要州
    ("新南威尔士州", "New South Wales", "澳大利亚", "en-AU", "AU", "AU:en", "英语"),
    ("维多利亚州", "Victoria Australia", "澳大利亚", "en-AU", "AU", "AU:en", "英语"),
    ("昆士兰州", "Queensland", "澳大利亚", "en-AU", "AU", "AU:en", "英语"),
    # 法国大区
    ("法兰西岛", "Ile-de-France", "法国", "fr", "FR", "FR:fr", "法语"),
    ("普罗旺斯-阿尔卑斯-蓝色海岸", "Provence Alpes Cote d'Azur", "法国", "fr", "FR", "FR:fr", "法语"),
    # 日本主要都道府县
    ("东京都", "東京都", "日本", "ja", "JP", "JP:ja", "日语"),
    ("大阪府", "大阪府", "日本", "ja", "JP", "JP:ja", "日语"),
    ("北海道", "北海道", "日本", "ja", "JP", "JP:ja", "日语"),
    # 墨西哥主要州
    ("墨西哥城", "Ciudad de Mexico", "墨西哥", "es-419", "MX", "MX:es-419", "西班牙语"),
    ("哈利斯科州", "Jalisco", "墨西哥", "es-419", "MX", "MX:es-419", "西班牙语"),
    # 印尼主要省
    ("雅加达", "Jakarta", "印度尼西亚", "id", "ID", "ID:id", "印尼语"),
    ("西爪哇省", "Jawa Barat", "印度尼西亚", "id", "ID", "ID:id", "印尼语"),
    # 韩国主要省市
    ("首尔", "서울", "韩国", "ko", "KR", "KR:ko", "韩语"),
    ("釜山", "부산", "韩国", "ko", "KR", "KR:ko", "韩语"),
    # 俄罗斯主要联邦主体
    ("莫斯科", "Москва", "俄罗斯", "ru", "RU", "RU:ru", "俄语"),
    ("圣彼得堡", "Санкт-Петербург", "俄罗斯", "ru", "RU", "RU:ru", "俄语"),
    # 南非主要省份
    ("豪登省", "Gauteng", "南非", "en-ZA", "ZA", "ZA:en", "英语"),
    ("西开普省", "Western Cape", "南非", "en-ZA", "ZA", "ZA:en", "英语"),
    # 尼日利亚主要州
    ("拉各斯州", "Lagos State", "尼日利亚", "en-NG", "NG", "NG:en", "英语"),
    # 阿根廷主要省
    ("布宜诺斯艾利斯", "Buenos Aires", "阿根廷", "es-419", "AR", "AR:es-419", "西班牙语"),
    # 埃及主要省
    ("开罗", "القاهرة", "埃及", "ar", "EG", "EG:ar", "阿拉伯语"),
]


ROOT = Path(__file__).resolve().parent
REVIEW_COUNTRIES = ['US','CA','BR','AR','GB','FR','DE','UA','TR','EG','NG','KE','ZA','IN','CN','JP','KR','ID','AU','NZ']
EXPANDED_COUNTRIES = ['US', 'CA', 'BR', 'AR', 'GB', 'FR', 'DE', 'UA', 'TR', 'EG', 'NG', 'KE', 'ZA', 'IN', 'CN', 'JP', 'KR', 'ID', 'AU', 'NZ', 'RU', 'VN', 'TH', 'MY', 'PH', 'SG', 'MM', 'KH', 'LA', 'BN', 'TL', 'CZ', 'IR', 'PK', 'BD', 'MA', 'SN', 'MX', 'ES', 'IT', 'PL', 'TW', 'HK']
EXPANDED_EXTRA_REGIONS = ['RU.48', 'RU.47', 'RU.66', 'RU.38', 'RU.73', 'ID.04', 'ID.02', 'VN.01', 'VN.79', 'TH.40', 'MY.12', 'MY.14', 'US.CA', 'IN.35', 'BR.27']
DEFAULTS = dict(max_items=30, workers=8, timeout=30, retries=1, per_host_interval=0.5,
                source_timeout=45, source_retries=1, host_cooldown=120,
                lookback='1d', direct_feeds=True, google_news=True, bing_news=True, google_trends=True,
                news_enabled=True, trends_enabled=True, dailyhot_base='https://api-hot.imsyy.top',
                sixty_base='https://60s.viki.moe',
                newsnow_base='https://newsnow.busiyi.world',
                newsnow_channels=NEWSNOW_DEFAULT_CHANNELS,
                rsshub_base='', rsshub_routes=[],
                reddit_boards=['worldnews','news','popular','technology'],
                curated_subdivisions=True, github_news=True, gdelt_enabled=True,
                rss_gateways_enabled=True, rss_gateways=RSS_GATEWAYS,
                extra_sources=[])


def utcnow():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def timestamp(value):
    if value is None or value == '':
        return '', 'missing'
    try:
        if re.fullmatch(r'\d{14}', str(value)):
            # GDELT seendate 采用 YYYYMMDDHHMMSS，不是 Unix 时间戳
            dt = datetime.strptime(str(value), '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat(timespec='seconds'), 'parsed'
        if isinstance(value,(int,float)) or re.fullmatch(r'\d{10,13}(\.\d+)?',str(value)):
            number = float(value)
            if number > 100_000_000_000:
                number /= 1000
            dt = datetime.fromtimestamp(number, timezone.utc)
        else:
            try:
                dt = parsedate_to_datetime(str(value))
            except (TypeError, ValueError):
                dt = datetime.fromisoformat(str(value).replace('Z','+00:00'))
            if dt.tzinfo is None:
                return '', 'timezone_unspecified'
        return dt.astimezone(timezone.utc).isoformat(timespec='seconds'), 'parsed'
    except (ValueError,TypeError,OverflowError,OSError):
        return '', 'unparsed'


def canonical_url(url):
    try:
        parts = urlsplit(str(url or ''))
        if parts.scheme not in ('http','https') or not parts.netloc:
            return ''
        # Do not strip identity-bearing parameters or decode Google News redirects.
        query = [(k,v) for k,v in parse_qsl(parts.query,keep_blank_values=True)
                 if not k.lower().startswith('utm_') and k.lower() not in ('fbclid','gclid')]
        return urlunsplit((parts.scheme.lower(),parts.netloc.lower(),parts.path,urlencode(query),''))
    except ValueError:
        return ''


class SourceTimeout(RuntimeError):
    """单个源超出时间预算；由上层决定重试一次或跳过。"""


class Fetcher:
    def __init__(self, config):
        self.config = config
        self.locks = defaultdict(threading.Lock)
        self.last = defaultdict(float)
        self.host_failures = defaultdict(int)
        self.host_errors = {}
        self.host_cooldown_until = defaultdict(float)
        self.guard = threading.Lock()
        self.requests = 0
        self.bytes = 0
        self.local = threading.local()
        self.regional_gate = RegionalGate()

    def begin(self, deadline=None):
        """开始一个源：重置计数器，并设置本源的绝对时间预算（monotonic 秒）。"""
        self.local.attempts = 0
        self.local.response_bytes = 0
        self.local.deadline = deadline

    def remaining(self):
        deadline = getattr(self.local, 'deadline', None)
        return None if deadline is None else deadline - time.monotonic()

    def mark_host_failure(self, host, text):
        with self.guard:
            self.host_failures[host] += 1
            self.host_errors[host] = text
            if self.host_failures[host] >= 2:
                # 只做限时冷却，冷却结束后自动恢复，避免整轮永久熔断。
                self.host_cooldown_until[host] = time.monotonic() + float(self.config.get('host_cooldown', 120))
                self.host_failures[host] = 0

    def __call__(self,url,headers=None):
        host = urlsplit(url).netloc
        budget = self.remaining()
        if budget is not None and budget <= 0.05:
            raise SourceTimeout('Source time budget exhausted before request: ' + url[:160])
        with self.guard:
            lock = self.locks[host]
            cooldown_until = self.host_cooldown_until.get(host, 0.0)
        if cooldown_until > time.monotonic():
            raise RegionalUnavailable('Host cooling down after repeated transport/rate-limit failures: ' + host + '; ' + self.host_errors.get(host, ''))
        # Requests to one host are serialized; the wait itself is bounded by the source budget.
        if not lock.acquire(timeout=-1 if budget is None else max(0.05, budget)):
            raise SourceTimeout('Timed out waiting for host lock: ' + host)
        try:
            for attempt in range(self.config['retries'] + 1):
                budget = self.remaining()
                if budget is not None and budget <= 0.05:
                    raise SourceTimeout('Source time budget exhausted while waiting for ' + host)
                delay = self.config['per_host_interval'] - (time.monotonic() - self.last[host])
                if delay > 0:
                    time.sleep(delay if budget is None else min(delay, budget))
                self.last[host] = time.monotonic()
                self.local.attempts = getattr(self.local,'attempts',0) + 1
                with self.guard:
                    self.requests += 1
                request_headers = {
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                                  'AppleWebKit/537.36 (KHTML, like Gecko) '
                                  'Chrome/124.0 Safari/537.36 GlobalNewsMerged/2.0',
                    'Accept': 'application/rss+xml, application/atom+xml, application/json, text/html;q=0.8, */*;q=0.5',
                    'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
                    'Accept-Encoding': 'gzip'}
                call_headers = dict(headers or {})
                call_timeout = float(call_headers.pop('_timeout', self.config['timeout']))
                budget = self.remaining()
                if budget is not None:
                    call_timeout = max(1.0, min(call_timeout, budget))
                request_headers.update(call_headers)
                request_url = url
                if host == 'www.googleapis.com' and self.config.get('youtube_api_key'):
                    request_url += '&key=' + self.config['youtube_api_key']
                try:
                    with urlopen(Request(request_url,headers=request_headers),timeout=call_timeout) as response:
                        content = response.read(8_000_001)
                        if len(content) > 8_000_000:
                            raise ValueError('Response exceeds 8 MB limit')
                        if response.headers.get('Content-Encoding') == 'gzip':
                            import io
                            with gzip.GzipFile(fileobj=io.BytesIO(content)) as compressed:
                                content = compressed.read(8_000_001)
                            if len(content) > 8_000_000:
                                raise ValueError('Decompressed response exceeds 8 MB limit')
                        self.local.response_bytes = getattr(self.local,'response_bytes',0) + len(content)
                        with self.guard:
                            self.bytes += len(content)
                            self.host_failures[host] = 0
                            self.host_cooldown_until[host] = 0.0
                            self.host_errors.pop(host,None)
                        return content
                except HTTPError as exc:
                    # Missing paths / unsupported editions do not mean the host is down.
                    host_wide=exc.code in (429,502,503,504)
                    retry_after=exc.headers.get('Retry-After','')
                    if host_wide and retry_after.isdigit() and int(retry_after)>30:
                        self.mark_host_failure(host, 'HTTP '+str(exc.code)+'; Retry-After '+retry_after+' seconds')
                        with self.guard:
                            self.host_cooldown_until[host] = time.monotonic() + min(int(retry_after), 600)
                        raise
                    if attempt >= self.config['retries'] or exc.code not in (408,429,500,502,503,504):
                        if host_wide:
                            self.mark_host_failure(host, 'HTTP '+str(exc.code))
                        raise
                    wait = min(30,2 ** attempt)
                    if retry_after.isdigit():
                        # Do not violate a long Retry-After; defer to the next external invocation.
                        if int(retry_after) > 30:
                            self.mark_host_failure(host, 'HTTP '+str(exc.code)+'; Retry-After '+retry_after)
                            raise
                        wait = max(wait,int(retry_after))
                    budget = self.remaining()
                    time.sleep(wait if budget is None else min(wait, max(0.0, budget)))
                except (URLError,TimeoutError,socket.timeout,ConnectionError) as exc:
                    if attempt >= self.config['retries']:
                        self.mark_host_failure(host, type(exc).__name__+': '+str(exc)[:300])
                        raise
                    budget = self.remaining()
                    time.sleep(min(4,2 ** attempt) if budget is None else min(min(4,2 ** attempt), max(0.0, budget)))
        finally:
            lock.release()
        raise RuntimeError('Request failed')


def probe_direct(fetcher):
    """探测能否直连公共 feed；不能则全部 RSS 走公共网关，避免逐个超时。

    探测本身也受时间预算约束（默认 24s），且 direct_feeds=False 时直接跳过，
    避免每次启动空转数分钟。
    """
    if not fetcher.config.get('direct_feeds', True):
        return False
    probe_url = 'https://feeds.bbci.co.uk/news/world/rss.xml'
    try:
        fetcher.begin(deadline=time.monotonic() + float(fetcher.config.get('probe_timeout', 24)))
        content = fetcher(probe_url, headers={'Accept': 'application/rss+xml', '_timeout': 8})
        return bool(parse_rss(content, probe_url))
    except Exception:
        return False


def run_source(s, fetcher, config, target_map, run_id, attempt=1, budget=None):
    started = time.monotonic()
    if budget is None:
        budget = float(config.get('source_timeout', 45))
    fetcher.begin(deadline=started + budget)
    status = dict(source_id=s['source_id'], name=s['name'], kind=s['kind'], adapter=s['adapter'],
                  endpoint=s['url'], target_id=s.get('target_id',''), status='', records_received=0,
                  records_exported=0, records_discarded=0, error='', started_utc=utcnow(), ended_utc='',
                  elapsed_seconds=0, request_attempts=0, response_bytes=0,
                  ranking_type=s.get('ranking_type','none'),notes=s.get('notes',''),
                  tier=s.get('tier_name',''), tier_priority=s.get('tier_priority',0),
                  attempt=attempt, time_budget_seconds=budget)
    output = []
    try:
        if s['adapter']=='regional_html' and s.get('html_mode') and hasattr(fetcher,'regional_gate'):
            raw=fetcher.regional_gate.run(s,lambda:collect(s,fetcher))
        else:
            raw = collect(s,fetcher)
        status['records_received'] = len(raw)
        target = target_map.get(s.get('target_id'),{})
        province = s.get('province_name') or target.get('region_name', '')
        seen = set()
        for ordinal,item in enumerate(raw,1):
            title = clean(item.get('title'))
            url = str(item.get('url') or '')
            normalized = canonical_url(url)
            if not title:
                raise ValueError('Empty title returned by adapter')
            publisher = clean(item.get('publisher') or s.get('publisher_name',''))
            identity = normalized or (title.casefold()+'|'+publisher.casefold())
            if s['kind']=='leaderboard':
                identity += '|' + title.casefold()
            article_id = hashlib.sha256(identity.encode()).hexdigest()[:24]
            # Preserve separate source/target observations, collapse only repetitions inside this source.
            if article_id in seen:
                status['records_discarded'] += 1
                continue
            seen.add(article_id)
            if len(output) >= config['max_items']:
                status['records_discarded'] += 1
                continue
            published,pub_state = timestamp(item.get('published_raw'))
            updated,update_state = timestamp(item.get('source_updated_raw'))
            age = ''
            if published:
                age = round((datetime.now(timezone.utc)-datetime.fromisoformat(published)).total_seconds()/3600,2)
            output.append(dict(run_id=run_id, article_id=article_id, source_id=s['source_id'],
                source_name=s['name'], title=title, url=url, canonical_url=normalized,
                url_status='valid_http' if normalized else 'missing_or_invalid',publisher=publisher,
                publisher_country=s.get('publisher_country',''),language=s.get('language',''),
                published_utc=published,published_raw=str(item.get('published_raw') or ''),
                published_parse_status=pub_state,age_hours=age,
                freshness_status='unknown' if age == '' else 'future_timestamp' if age < -0.25 else 'older_than_query_window' if age > int(config['lookback'][:-1]) * (24 if config['lookback'].endswith('d') else 1) else 'within_query_window',
                source_updated_utc=updated,source_updated_raw=str(item.get('source_updated_raw') or ''),
                source_updated_parse_status=update_state,fetched_utc=utcnow(),
                target_id=target.get('target_id',''),target_country_code=target.get('country_code',''),
                target_country_name=target.get('country_name',''),target_region_code=target.get('region_code',''),
                target_region_name=target.get('region_name',''),target_geo_level=target.get('geo_level',''),
                province=province,
                province_source=('curated' if s.get('province_name') else
                                 'geo_admin1' if target.get('region_name') else ''),
                fetch_channel=s.get('_fetch_channel',''),
                geo_evidence=s.get('geo_evidence','query_target_only' if target else 'unknown'),
                event_country_code='',event_region_code='',event_location_status='unverified',
                query=s.get('query',''),edition_country=s.get('edition_country',''),
                audience_country=s.get('audience_country',''),
                rank=item.get('rank') if s['kind']=='leaderboard' else None,
                ranking_type=s.get('ranking_type','none'),feed_position=ordinal,
                metric_raw=str(item.get('metric_raw') if item.get('metric_raw') is not None else ''),
                metric_comparable_across_platforms=False,summary=clean(item.get('summary')),
                endpoint=s['url'],notes=s.get('notes','')))
        status['status'] = 'ok' if output else 'empty'
        status['records_exported'] = len(output)
    except SourceTimeout as exc:
        status.update(status='timeout',error=str(exc))
    except RegionalUnavailable as exc:
        status.update(status='skipped_provider_unavailable',error=str(exc))
    except NotImplementedError as exc:
        status.update(status='requires_access',error=str(exc))
    except HTTPError as exc:
        status.update(status='http_error',error=f'HTTP {exc.code} {exc.reason}')
    except (socket.timeout, TimeoutError) as exc:
        status.update(status='timeout',error=f'{type(exc).__name__}: {exc}')
    except Exception as exc:
        output = []
        text = f'{type(exc).__name__}: {exc}'
        # 网关把超时包进 ValueError 时，仍按超时归类，便于"重试一次再跳过"。
        timed_out = 'timed out' in text.lower() or 'TimeoutError' in text or 'Timeout' in text
        status.update(status='timeout' if timed_out else 'error', error=text)
    # Do not expose credentials even when the transport includes them in an exception.
    secret = config.get('youtube_api_key','')
    if secret:
        status['error'] = status['error'].replace(secret,'[REDACTED]')
    status.update(ended_utc=utcnow(),elapsed_seconds=round(time.monotonic()-started,3),
                  request_attempts=getattr(fetcher.local,'attempts',0),response_bytes=getattr(fetcher.local,'response_bytes',0),
                  fetch_channel=s.get('_fetch_channel',''))
    return s['kind'],output,status


def run_source_with_retry(s, fetcher, config, target_map, run_id):
    """单个源：超时自动重试一次，再次超时就跳过（不阻塞其余源）。"""
    attempts = int(config.get('source_retries', 1)) + 1
    budget = float(config.get('source_timeout', 45))
    attempt = 0
    while True:
        attempt += 1
        kind, rows, status = run_source(s, fetcher, config, target_map, run_id, attempt=attempt, budget=budget)
        if status['status'] in ('ok', 'empty'):
            return kind, rows, status
        retryable = status['status'] == 'timeout'
        if not retryable or attempt >= attempts:
            if attempt > 1:
                note = status.get('notes') or ''
                status['notes'] = (note + ' | retried ' + str(attempt - 1) + ' time(s), still ' + status['status']).strip(' |')
                status['final_status'] = status['status']
                if status['status'] == 'timeout':
                    status['status'] = 'timeout_skipped'
            return kind, rows, status


FIELDS = ['run_id','article_id','source_id','source_name','title','url','canonical_url','url_status',
          'publisher','publisher_country','language','published_utc','published_raw','published_parse_status',
          'age_hours','freshness_status','source_updated_utc','source_updated_raw','source_updated_parse_status','fetched_utc',
          'target_id','target_country_code','target_country_name','target_region_code','target_region_name','target_geo_level',
          'province','province_source','fetch_channel',
          'geo_evidence','event_country_code','event_region_code','event_location_status','query','edition_country',
          'audience_country','rank','ranking_type','feed_position','metric_raw','metric_comparable_across_platforms','summary','endpoint','notes']







def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config',type=Path,help='Optional JSON configuration input; collected data is UTF-8 JSON')
    parser.add_argument('--profile',choices=['full','review','expanded'],default='full',help='full: all catalog targets; review: 20 countries/three regions each; expanded: 43 countries/46 selected regions')
    parser.add_argument('--countries',help='ISO2 comma-separated selection, e.g. CN,US,BR; overrides review country selection')
    parser.add_argument('--regions',help='Exact GeoNames admin1 IDs, comma separated, e.g. US.CA,CN.30; select these regions plus requested countries')
    parser.add_argument('--no-regions',action='store_true')
    parser.add_argument('--news-only',action='store_true')
    parser.add_argument('--trends-only',action='store_true')
    parser.add_argument('--max-items',type=int)
    parser.add_argument('--max-sources',type=int,help='Explicit bounded test; unattempted sources reported as not_selected')
    parser.add_argument('--source-timeout',type=float,help='Per-attempt time budget for one source in seconds (default 45)')
    parser.add_argument('--source-retries',type=int,help='Retries after a source times out before skipping it (default 1)')
    parser.add_argument('--workers',type=int,help='Concurrent source workers (default 8)')
    parser.add_argument('--source',action='append',help='Exact source ID or prefix; may repeat')
    args = parser.parse_args(argv)
    config = dict(DEFAULTS)
    if args.config:
        try:
            supplied=json.loads(args.config.read_text(encoding='utf-8-sig'))
            if not isinstance(supplied,dict):
                parser.error('Configuration must be a JSON object')
            config.update(supplied)
        except (OSError,ValueError) as error:
            parser.error('Cannot read configuration: '+str(error))
    config['youtube_api_key'] = os.environ.get('YOUTUBE_API_KEY','')
    if args.max_items is not None:
        config['max_items'] = args.max_items
    if args.workers is not None:
        config['workers'] = args.workers
    if args.source_timeout is not None:
        config['source_timeout'] = args.source_timeout
    if args.source_retries is not None:
        config['source_retries'] = args.source_retries
    for key,low,high in [('max_items',1,1000),('workers',1,32),('timeout',1,120),('retries',0,3),('source_retries',0,3)]:
        if isinstance(config[key],bool) or not isinstance(config[key],int) or not low <= config[key] <= high:
            parser.error(f'{key} must be an integer in {low}..{high}')
    if isinstance(config['source_timeout'],bool) or not isinstance(config['source_timeout'],(int,float)) or not math.isfinite(config['source_timeout']) or not 5 <= config['source_timeout'] <= 600:
        parser.error('source_timeout must be a number in 5..600 seconds')
    if isinstance(config['per_host_interval'],bool) or not isinstance(config['per_host_interval'],(int,float)) or not math.isfinite(config['per_host_interval']) or config['per_host_interval'] < 0.1:
        parser.error('per_host_interval must be at least 0.1 seconds')
    if not isinstance(config['lookback'],str) or not re.fullmatch(r'[1-9]\d{0,2}[hd]',config['lookback']):
        parser.error('lookback must look like 24h or 1d (1..999)')
    if args.news_only and args.trends_only:
        parser.error('--news-only and --trends-only are mutually exclusive')
    if args.max_sources is not None and args.max_sources < 1:
        parser.error('--max-sources must be positive')
    if args.news_only:
        config['trends_enabled'] = False
    if args.trends_only:
        config['news_enabled'] = False
    all_targets = load_targets()
    all_codes = {t['country_code'] for t in all_targets}
    countries = {c.strip().upper() for c in args.countries.split(',') if c.strip()} if args.countries else set(REVIEW_COUNTRIES) if args.profile=='review' else set(EXPANDED_COUNTRIES) if args.profile=='expanded' else all_codes
    if countries - all_codes:
        parser.error('Unknown country codes: '+','.join(sorted(countries-all_codes)))
    region_ids = {r.strip() for r in args.regions.split(',') if r.strip()} if args.regions else None
    if region_ids is None and args.profile=='expanded':
        region_ids={t['target_id'] for t in all_targets if t['geo_level']=='admin1' and t['country_code'] in countries and (t['country_code']=='CN' or t['target_id'] in EXPANDED_EXTRA_REGIONS)}
    if region_ids and region_ids - {t['target_id'] for t in all_targets if t['geo_level']=='admin1'}:
        parser.error('Unknown region IDs; see geographic_coverage in JSON output')
    selected = []
    region_counts = Counter()
    for t in all_targets:
        if t['geo_level']=='country':
            if t['country_code'] in countries:
                selected.append(t)
        elif not args.no_regions:
            if region_ids is not None:
                if t['target_id'] in region_ids:
                    selected.append(t)
            elif t['country_code'] in countries:
                if args.profile!='review' or region_counts[t['country_code']]<3:
                    selected.append(t)
                    region_counts[t['country_code']] += 1
    target_map = {t['target_id']:t for t in all_targets}
    all_sources = build_sources(config,all_targets)
    selected_ids = {t['target_id'] for t in selected}
    sources = [s for s in all_sources if (not s.get('target_id') or s['target_id'] in selected_ids)
               and (not s.get('audience_country') or s['audience_country']=='CN' or s['audience_country'] in countries)]
    if args.news_only:
        sources=[s for s in sources if s['kind']=='news']
    if args.trends_only:
        sources=[s for s in sources if s['kind']=='leaderboard']
    if args.source:
        sources = [s for s in sources if any(s['source_id'].startswith(p) for p in args.source)]
    # 分级排序：谷歌新闻 → 大型新闻机构 → 其它检索 → 地方媒体 → 聚合 → 热榜 → 趋势。
    # 排序只决定抓取先后（并发池按此顺序取任务），不改变筛选结果。
    for s in sources:
        s['tier_priority'], s['tier_name'] = source_tier(s)
    sources.sort(key=lambda s: s['tier_priority'])
    if args.max_sources:
        sources = sources[:args.max_sources]
    if not sources:
        parser.error('No sources selected')
    run_id = uuid.uuid4().hex
    started = utcnow()
    fetcher = Fetcher(config)
    config['direct_ok'] = probe_direct(fetcher)
    print('Direct feed access: ' + ('yes' if config['direct_ok'] else
          'no - public RSS gateways will be used'), flush=True, file=sys.stderr)
    news,leaderboards,statuses = [],[],[]
    tier_counts = Counter(s['tier_name'] for s in sources)
    print('Source tiers: ' + ', '.join(f'{name}={tier_counts[name]}' for name in
          sorted(tier_counts, key=lambda n: min(p for p in TIER_NAMES if TIER_NAMES[p] == n))), flush=True, file=sys.stderr)
    print(f'Run {run_id}: {len(sources)} sources, {len(selected)} geographic targets; profile={args.profile}'
          f'; source_timeout={config["source_timeout"]}s x{int(config["source_retries"]) + 1} attempt(s)',flush=True,file=sys.stderr)
    interrupted = False
    pool = ThreadPoolExecutor(max_workers=config['workers'])
    futures = {pool.submit(run_source_with_retry,s,fetcher,config,target_map,run_id):s for s in sources}
    try:
        for future in as_completed(futures):
            kind,rows,status = future.result()
            (news if kind=='news' else leaderboards).extend(rows)
            statuses.append(status)
            if len(statuses)%20==0 or len(statuses)==len(sources):
                done = Counter(s['status'] for s in statuses)
                print(f'{len(statuses)}/{len(sources)} sources completed; news={len(news)}, chart rows={len(leaderboards)}; '
                      f'ok={done["ok"]}, timeout_skipped={done["timeout_skipped"]}, error={done["error"]}',flush=True,file=sys.stderr)
    except KeyboardInterrupt:
        interrupted = True
        print('Interrupted: waiting for in-flight requests and saving partial JSON.',flush=True,file=sys.stderr)
        for future in futures:
            future.cancel()
    finally:
        pool.shutdown(wait=True,cancel_futures=interrupted)
    collected_ids = {s['source_id'] for s in statuses}
    for future,s in futures.items():
        if s['source_id'] in collected_ids:
            continue
        if future.done() and not future.cancelled():
            kind,rows,status = future.result()
            (news if kind=='news' else leaderboards).extend(rows)
            statuses.append(status)
        else:
            statuses.append(dict(source_id=s['source_id'],name=s['name'],kind=s['kind'],adapter=s['adapter'],endpoint=s['url'],target_id=s.get('target_id',''),status='cancelled',error='Run interrupted before source completed'))
    order = {s['source_id']:i for i,s in enumerate(sources)}
    statuses.sort(key=lambda s:order[s['source_id']])
    news.sort(key=lambda r:(order[r['source_id']],r['feed_position']))
    leaderboards.sort(key=lambda r:(order[r['source_id']],r['feed_position']))
    meta = dict(run_id=run_id,started_utc=started,ended_utc=utcnow(),profile=args.profile,
                direct_feed_access=config['direct_ok'],
                run_status='interrupted' if interrupted else 'completed_with_gaps' if any(s['status']!='ok' for s in statuses) else 'completed',
                countries_selected=len(countries),geographic_targets_selected=len(selected),
                geographic_catalog_targets=len(all_targets),sources_selected=len(sources),
                sources_in_inventory=len(all_sources),http_attempts=fetcher.requests,response_bytes=fetcher.bytes,
                max_items_per_source=config['max_items'],lookback=config['lookback'],
                workers=config['workers'],per_host_interval=config['per_host_interval'],
                source_timeout=config['source_timeout'],source_retries=config['source_retries'],
                tier_counts=dict(Counter(s.get('tier_name','') for s in sources)),
                news_only=args.news_only,trends_only=args.trends_only,
                source_filters=' | '.join(args.source or []),max_sources=args.max_sources or '',
                regions_filter=args.regions or '',countries_filter=args.countries or '')
    document = emit_json(news,leaderboards,statuses,meta)
    print('Source status:',dict(Counter(s['status'] for s in statuses)),flush=True,file=sys.stderr)
    for tier in sorted({s.get('tier','') for s in statuses}):
        rows=[s for s in statuses if s.get('tier','')==tier]
        ok=sum(1 for s in rows if s['status']=='ok')
        print(f'  tier {tier}: {ok}/{len(rows)} ok',flush=True,file=sys.stderr)
    print(f'News observations={len(news)}; leaderboard observations={len(leaderboards)}; '
          f'articles in output={document["total"]}',flush=True,file=sys.stderr)
    print('Result JSON printed to stdout (no files written).',flush=True,file=sys.stderr)
    return 130 if interrupted else 0 if document['data'] else 2


# ---- JSON 组装与控制台输出 ----
def beijing_from_utc(value):
    """UTC ISO 时间 -> 北京时间 ISO 时间；无法解析时返回空串。"""
    if not value:
        return ''
    try:
        dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone(timedelta(hours=8))).isoformat(timespec='seconds')
    except Exception:
        return ''


def datetime_text(value):
    """ISO 时间 -> 'YYYY-MM-DD HH:MM:SS'（保留原时区偏移），便于直接入库 DATETIME 列。"""
    if not value:
        return ''
    try:
        dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.strftime('%Y-%m-%d %H:%M:%S')
    except Exception:
        return str(value)


def build_document(news,leaderboards,statuses,meta):
    """组装控制台输出文档：五键 {code, message, total, generate_time, data}；不推断事件地点。"""
    news=[dict(row,age_hours=None if row.get('age_hours')=='' else row.get('age_hours')) for row in news]
    leaderboards=[dict(row,age_hours=None if row.get('age_hours')=='' else row.get('age_hours')) for row in leaderboards]

    # ---- 跨源去重后的主数据数组：data ----
    # 同一规范化 URL（无 URL 时用归一化标题）只保留一条；多源命中合并到 sources 与 observations。
    article_map = {}
    for kind, rows in (('news', news), ('leaderboard', leaderboards)):
        for row in rows:
            title_key = re.sub(r'\W+', '', str(row.get('title', '')).casefold())
            key = row.get('canonical_url') or ('T:' + title_key)
            if not key or key == 'T:':
                continue
            if key in article_map:
                existing = article_map[key]
                existing['observations'] += 1
                if row['source_id'] not in existing['sources']:
                    existing['sources'].append(row['source_id'])
                for dest, src in (('published_utc','published_utc'), ('summary','summary'),
                                  ('province','province'), ('country','target_country_name'),
                                  ('region','target_region_name')):
                    if not existing.get(dest) and row.get(src):
                        existing[dest] = row[src]
                if not existing.get('published_beijing') and row.get('published_utc'):
                    existing['published_beijing'] = beijing_from_utc(row['published_utc'])
                continue
            article_map[key] = dict(
                article_id=row['article_id'],
                title=row['title'], url=row['url'], canonical_url=row.get('canonical_url',''),
                source=row.get('publisher') or row.get('source_name',''),
                source_id=row['source_id'], source_name=row['source_name'],
                kind=kind,
                country=row.get('target_country_name') or row.get('publisher_country') or '',
                country_code=row.get('target_country_code') or row.get('publisher_country') or '',
                province=row.get('province') or '',
                province_source=row.get('province_source') or '',
                region=row.get('target_region_name') or '',
                region_code=row.get('target_region_code') or '',
                language=row.get('language') or '',
                published_utc=row.get('published_utc') or '',
                published_beijing=beijing_from_utc(row.get('published_utc')),
                published_parse_status=row.get('published_parse_status',''),
                fetched_utc=row.get('fetched_utc') or '',
                summary=row.get('summary') or '',
                rank=row.get('rank'), ranking_type=row.get('ranking_type') or '',
                metric_raw=row.get('metric_raw') or '',
                geo_evidence=row.get('geo_evidence') or '',
                fetch_channel=row.get('fetch_channel') or '',
                observations=1, sources=[row['source_id']])
    articles = sorted(article_map.values(),
                      key=lambda a: (a.get('published_utc') or '', a.get('title') or ''),
                      reverse=True)
    # data 每条记录只保留标量字段：sources 数组拼成字符串，时间统一成 MySQL DATETIME 文本
    for article in articles:
        article['sources'] = ' | '.join(article.get('sources') or [])
        for field in ('published_utc', 'published_beijing', 'fetched_utc'):
            article[field] = datetime_text(article.get(field))

    return dict(
        code=200,
        message='success' if articles else 'no data',
        total=len(articles),
        generate_time=datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S'),
        data=articles,
    )


def emit_json(news,leaderboards,statuses,meta):
    """组装结果并直接打印到控制台（stdout）；不生成任何文件。"""
    document=build_document(news,leaderboards,statuses,meta)
    text=json.dumps(document,ensure_ascii=False,allow_nan=False,indent=2)+'\n'
    payload=text.encode('utf-8',errors='strict')
    stream=getattr(sys.stdout,'buffer',None)
    if stream is not None:
        stream.write(payload)
        stream.flush()
    else:
        sys.stdout.write(text)
        sys.stdout.flush()
    return document

if __name__=='__main__':
    for stream in (sys.stdout,sys.stderr):
        if hasattr(stream,'reconfigure'):
            stream.reconfigure(encoding='utf-8',errors='strict')
    raise SystemExit(main())
