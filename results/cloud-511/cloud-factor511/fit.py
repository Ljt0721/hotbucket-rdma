from util511 import *
import numpy as np,pickle,sklearn
from sklearn.linear_model import Ridge
from sklearn.tree import DecisionTreeRegressor
from sklearn.ensemble import RandomForestRegressor
check(R/'design.sha256')
assert not (R/'main').exists()
a=read(R/'cal/labels.csv');assert len(a)==81
X=np.array([features(x) for x in a],float);y=np.array([float(x['mean_ms']) for x in a])
mu=X.mean(0);scale=X.std(0)
lr=Ridge(alpha=3).fit((X-mu)/scale,y);w=lr.coef_/scale
tree=DecisionTreeRegressor(max_depth=3,min_samples_leaf=4,random_state=511123).fit(X,y)
forest=RandomForestRegressor(n_estimators=64,max_depth=4,min_samples_leaf=3,random_state=511123,n_jobs=1).fit(X,y)
with (R/'models.pkl').open('wb') as f:pickle.dump((mu,scale,lr,tree,forest),f)
def export(t,k=0):
 if t.children_left[k]<0:return str(float(t.value[k,0,0]))
 return '(x%d <= %.17g ? %s : %s)'%(t.feature[k],t.threshold[k],export(t,t.children_left[k]),export(t,t.children_right[k]))
s='else if(q.admission=="ridge")score=(%.17g)+(%.17g)*x0+(%.17g)*x1+(%.17g)*x2;\n'%tuple([lr.intercept_-mu@w]+w.tolist())
s+='else if(q.admission=="tree")score='+export(tree.tree_)+';\n'
s+='else if(q.admission=="forest")score=('+'+\n'.join('('+export(e.tree_)+')' for e in forest.estimators_)+')/64.;\n'
(R/'models.inc').write_text(s)
save(R/'fit.json',dict(mean=y.mean(),positive=int(sum(y>0)),n=len(a),sklearn=sklearn.__version__,coefficients=w.tolist(),intercept=lr.intercept_-mu@w))
print(js(R/'fit.json'))
